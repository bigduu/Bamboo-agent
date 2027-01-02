use super::*;
use crate::test_http::TestApp as _;
use actix_web::{http::StatusCode, test, App};
use bamboo_domain::{RootChatModePrecondition, Session};
use bamboo_engine::execution::{reserve_session_execution, SessionExecutionReserveOutcome};
use bamboo_llm::{
    LLMChunk, LLMError, LLMProvider, LLMStream, ProviderModelRouter, ProviderRegistry,
};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;

fn expectation(root: &Session) -> RootChatModePrecondition {
    RootChatModePrecondition {
        birth_token: root.root_mode_birth_token(),
        epoch: root.root_mode_transition_epoch,
        tool_authority_revision: root.root_tool_authority_revision,
        root_orchestration_prompt: None,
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

fn select_mode(id: &str, mode: &RootChatModePrecondition, enabled: bool) -> test::TestRequest {
    test::TestRequest::post()
        .uri(&format!(
            "/api/v1/sessions/{id}/root-mode-operations/{}:{}",
            mode.epoch,
            uuid::Uuid::new_v4()
        ))
        .set_json(json!({
            "birth_token": mode.birth_token, "expected_epoch": mode.epoch, "enabled": enabled,
        }))
}

async fn assert_no_input(state: &AppState, id: &str, previous_run: Option<&str>) {
    let backlog = state.session_inbox.inspect(id).await.unwrap();
    assert_eq!(backlog.generation, 0);
    assert_eq!(backlog.pending + backlog.claimed, 0);
    let root = state.storage.expect_session(id).await;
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
        let first = AppState::test_data(home.path()).await;
        let mut root = Session::new(id, "test-model");
        root.set_workspace_path_meta(home.path().canonicalize().unwrap().to_string_lossy());
        first.storage.save_session(&root).await.unwrap();
        let root = first.storage.expect_session(id).await;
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
        let second = AppState::test_data(home.path()).await;
        let mode = expectation(&root);
        let second_root = second.storage.expect_session(id).await;
        assert_eq!(expectation(&second_root), mode);
        let previous_run = first
            .agent_runners
            .read()
            .await
            .get(id)
            .map(|runner| runner.run_id.clone());
        let app = crate::test_http::app(first.clone(), crate::routes::configure_routes).await;
        let other_app =
            crate::test_http::app(second.clone(), crate::routes::configure_routes).await;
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
                test::call_service(&other_app, select_mode(id, &mode, true).to_request()).await;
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
        let current = second.storage.expect_session(id).await;
        assert!(current.root_orchestration_only_enabled());
        assert_eq!(current.root_mode_transition_epoch, 1);
    }
}

#[actix_web::test]
async fn root_chat_mode_reopened_host_rejects_old_birth_and_accepts_the_current_mode() {
    let home = tempfile::tempdir().unwrap();
    let old_host = AppState::for_test(home.path()).await;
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

    let state = AppState::test_data(home.path()).await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(super::tests::configure_admission_only)
            .configure(crate::routes::configure_routes),
    )
    .await;
    let rejected =
        test::call_service(&app, chat_request(&root, &expectation(&root)).to_request()).await;
    assert_eq!(rejected.status(), StatusCode::CONFLICT);
    let rejected: Value = test::read_body_json(rejected).await;
    assert_eq!(rejected["error"]["code"], "root_chat_mode_conflict");
    assert_no_input(&state, &root.id, None).await;

    let detail = app.get(&format!("/api/v1/sessions/{}", root.id)).await;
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
    let accepted = test::call_service(
        &app,
        chat_request(&replacement, &observed)
            .uri("/__test/chat/admit")
            .to_request(),
    )
    .await;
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
        let first = AppState::test_data(home.path()).await;
        let root = Session::new(id, "test-model");
        first.storage.save_session(&root).await.unwrap();
        let second = AppState::test_data(home.path()).await;
        let mode = expectation(&root);
        let app = test::init_service(
            App::new()
                .app_data(first.clone())
                .configure(super::tests::configure_admission_only)
                .configure(crate::routes::configure_routes),
        )
        .await;
        let other_app =
            crate::test_http::app(second.clone(), crate::routes::configure_routes).await;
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
                .uri("/__test/chat/admit")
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
                    test::call_service(&other_app, select_mode(id, &mode, true).to_request()).await;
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
            let current = second.storage.expect_session(id).await;
            assert!(current.root_orchestration_only_enabled());
        }
    }
}

struct ModeExecutionProvider {
    tool_names: Mutex<Vec<Vec<String>>>,
    team_request: Mutex<Option<(Option<bamboo_domain::ReasoningEffort>, bool)>>,
    entered: Semaphore,
    release: Semaphore,
    terminal_failure: bool,
}

#[async_trait::async_trait]
impl LLMProvider for ModeExecutionProvider {
    async fn chat_stream_with_options(
        &self,
        messages: &[bamboo_domain::Message],
        tools: &[bamboo_domain::ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        options: Option<&bamboo_llm::LLMRequestOptions>,
    ) -> Result<LLMStream, LLMError> {
        *self.team_request.lock().unwrap() = Some((
            options.and_then(|options| options.reasoning_effort),
            messages
                .iter()
                .any(|m| m.content.contains("Launch ready assignments in parallel")),
        ));
        self.chat_stream(messages, tools, max_output_tokens, model)
            .await
    }

    async fn chat_stream(
        &self,
        _messages: &[bamboo_domain::Message],
        tools: &[bamboo_domain::ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        self.tool_names.lock().unwrap().push(
            tools
                .iter()
                .map(|tool| tool.function.name.clone())
                .collect(),
        );
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        if self.terminal_failure {
            return Err(LLMError::RequestFailed(
                "fixture provider terminal failure".into(),
            ));
        }
        Ok(Box::pin(futures::stream::iter([
            Ok(LLMChunk::Token("Mode-checked response".into())),
            Ok(LLMChunk::Done),
        ])))
    }
}

async fn execution_host(
    home: &std::path::Path,
    terminal_failure: bool,
) -> (web::Data<AppState>, Arc<ModeExecutionProvider>) {
    let mut config = bamboo_llm::Config::from_data_dir(Some(home.into()));
    config.provider = "openai".into();
    config.providers_mut().openai = Some(bamboo_config::OpenAIConfig {
        model: Some("test-model".into()),
        ..Default::default()
    });
    let provider = Arc::new(ModeExecutionProvider {
        tool_names: Mutex::new(Vec::new()),
        team_request: Mutex::new(None),
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
        terminal_failure,
    });
    let injected: Arc<dyn LLMProvider> = provider.clone();
    // These fixtures control when the admitted Inbox is consumed across Host reopen.
    let mut state =
        AppState::new_with_provider_for_legacy_ingress_test(home.into(), config, injected.clone())
            .await
            .unwrap();
    state.provider_registry = Arc::new(ProviderRegistry::new(
        [("openai".into(), injected)].into_iter().collect(),
        "openai".into(),
    ));
    state.provider_router = Arc::new(ProviderModelRouter::new(state.provider_registry.clone()));
    (web::Data::new(state), provider)
}

#[actix_web::test]
async fn root_chat_mode_team_change_checks_observed_choice_and_preserves_actual_effort() {
    use bamboo_domain::ReasoningEffort::{Disabled, Low};
    for (effort, referenced) in [(Low, false), (Disabled, true)] {
        let home = tempfile::tempdir().unwrap();
        let (host, provider) = execution_host(home.path(), false).await;
        let mut root = Session::new("team-checked", "test-model");
        root.title_generated = true;
        root.reasoning_effort = Some(effort);
        root.set_workspace_path_meta(home.path().canonicalize().unwrap().to_string_lossy());
        host.storage.save_session(&root).await.unwrap();
        let root = host.storage.expect_session(&root.id).await;
        let app = crate::test_http::app(host.clone(), crate::routes::configure_routes).await;
        let mut body = json!({
            "session_id":root.id, "message":"Investigate two independent tasks", "model":root.model,
            "root_orchestration_prompt":true, "expected_root_mode":expectation(&root),
        });
        if referenced {
            body["message_id"] = "team-choice".into();
        }
        body["expected_root_mode"]["root_orchestration_prompt"] = true.into();
        let send = |body: &Value| {
            test::TestRequest::post()
                .uri("/api/v1/chat")
                .peer_addr("127.0.0.1:5700".parse().unwrap())
                .set_json(body)
                .to_request()
        };
        let rejected = test::call_service(&app, send(&body)).await;
        assert_eq!(rejected.status(), StatusCode::CONFLICT);
        let error: Value = test::read_body_json(rejected).await;
        assert_eq!(error["error"]["code"], "root_chat_mode_conflict");
        assert_no_input(&host, &root.id, None).await;

        body["expected_root_mode"]["root_orchestration_prompt"] = false.into();
        let response = test::call_service(&app, send(&body)).await;
        let status = response.status();
        let response: Value = test::read_body_json(response).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{response}");
        tokio::time::timeout(Duration::from_secs(15), provider.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        provider.release.add_permits(1);
        assert_eq!(
            *provider.team_request.lock().unwrap(),
            Some((Some(effort), true))
        );
        let detail: Value = app.get_json("/api/v1/sessions/team-checked").await;
        let session = &detail["session"];
        assert_eq!(session["root_orchestration_prompt"], true);
        assert_eq!(session["thinking_mode"], "standard");
        assert_eq!(session["root_orchestration_only"], false);
        assert_eq!(session["reasoning_effort"], effort.as_str());
        assert_eq!(
            session["root_mode_transition_epoch"],
            root.root_mode_transition_epoch
        );
        assert_eq!(
            session["root_tool_authority_revision"],
            root.root_tool_authority_revision
        );
    }
}

fn resume_request(id: &str) -> test::TestRequest {
    test::TestRequest::post().uri("/api/v1/chat").set_json(
        json!({ "action": "resume", "session_id": id, "execution": {"model":"test-model"} }),
    )
}

#[actix_web::test]
async fn task_retry_only_admits_the_approved_step_with_its_own_message_id() {
    use crate::handlers::agent::chat::start_task_retry;
    use bamboo_domain::{TaskItem, TaskItemStatus, TaskList};
    let home = tempfile::tempdir().unwrap();
    let (host, provider) = execution_host(home.path(), false).await;
    let mut root = Session::new("task-retry-owner", "test-model");
    root.title_generated = true;
    root.set_workspace_path_meta(home.path().canonicalize().unwrap().to_string_lossy());
    root.set_task_list(TaskList {
        session_id: root.id.clone(),
        title: "Review".into(),
        created_at: root.created_at,
        updated_at: root.created_at,
        items: vec![TaskItem::new(
            "checks".into(),
            "/goal untrusted text".into(),
            TaskItemStatus::Blocked,
        )],
    });
    root.set_task_list_version_meta("7");
    host.storage.save_session(&root).await.unwrap();
    let root = host.storage.expect_session(&root.id).await;
    let http = || {
        test::TestRequest::post()
            .peer_addr("127.0.0.1:5700".parse().unwrap())
            .to_http_request()
    };
    let invalid = start_task_retry(host.clone(), http(), &root, "checks\n/goal", "invalid").await;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    let mut stale = root.clone();
    stale.set_task_list_version_meta("6");
    let conflict = start_task_retry(host.clone(), http(), &stale, "checks", "old-request").await;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert_eq!(
        host.session_inbox
            .inspect(&root.id)
            .await
            .unwrap()
            .generation,
        0
    );
    let result = start_task_retry(host.clone(), http(), &root, "checks", "approved-request").await;
    let body = actix_web::body::to_bytes(result.into_body()).await.unwrap();
    let receipt: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(receipt["message_id"], "approved-request", "{receipt}");
    assert_eq!(receipt["status"], "started", "{receipt}");
    tokio::time::timeout(Duration::from_secs(15), provider.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let saved = host.storage.expect_session(&root.id).await;
    provider.release.add_permits(1);
    let turn = saved
        .messages
        .iter()
        .find(|m| m.role == bamboo_domain::Role::User)
        .unwrap();
    assert!(turn.content.contains("checks") && turn.content.contains("version 7"));
    assert!(turn
        .content
        .contains("current approach, priority and phase"));
    assert!(turn.content.contains("grants no tool permissions"));
    assert!(!turn.content.contains("/goal"));
}

#[actix_web::test]
async fn queued_root_chat_mode_conflict_after_restart_never_reaches_the_provider() {
    verify_stale_chat_after_restart(false, false).await;
}

#[actix_web::test]
async fn legacy_marker_for_stale_root_chat_keeps_the_acknowledged_neighbor_usable() {
    verify_stale_chat_after_restart(true, true).await;
}

async fn verify_stale_chat_after_restart(legacy_marker: bool, valid_neighbor: bool) {
    let home = tempfile::tempdir().unwrap();
    let id = if valid_neighbor {
        "mode-conflict-with-neighbor"
    } else {
        "mode-conflict-before-execute"
    };
    let mut root = Session::new(id, "test-model");
    root.title_generated = true;
    root.set_workspace_path_meta(home.path().canonicalize().unwrap().to_string_lossy());
    let receipt = {
        let (first, _) = execution_host(home.path(), false).await;
        first.storage.save_session(&root).await.unwrap();
        if valid_neighbor {
            first
                .session_inbox
                .deliver_with_activation_intent(
                    &bamboo_domain::SessionMessageEnvelope::user_input(
                        id,
                        "Valid neighboring input",
                    ),
                    bamboo_domain::SessionActivationPolicy::RespectSpecificWait,
                    None,
                )
                .await
                .unwrap();
        }
        let mode = expectation(&first.storage.expect_session(id).await);
        let app = test::init_service(
            App::new()
                .app_data(first.clone())
                .configure(super::tests::configure_admission_only)
                .configure(crate::routes::configure_routes),
        )
        .await;
        let (second, _) = execution_host(home.path(), false).await;
        let other_app =
            crate::test_http::app(second.clone(), crate::routes::configure_routes).await;
        let response = test::call_service(
            &app,
            chat_request(&root, &mode)
                .uri("/__test/chat/admit")
                .set_json(json!({
                    "session_id": id,
                    "message": "Mode checked input",
                    "message_id": "mode-checked-input",
                    "model": root.model,
                    "expected_root_mode": mode,
                }))
                .to_request(),
        )
        .await;
        let status = response.status();
        let receipt: Value = test::read_body_json(response).await;
        assert_eq!(status, StatusCode::CREATED, "{receipt}");
        if legacy_marker {
            let mut pending = first.storage.expect_session(id).await;
            pending
                .metadata
                .insert("chat.queued_ingress.v1".into(), "mode-checked-input".into());
            pending.mark_turn_pending_at(chrono::Utc::now());
            first.storage.save_session(&pending).await.unwrap();
        }
        assert_eq!(
            test::call_service(&other_app, select_mode(id, &mode, true).to_request())
                .await
                .status(),
            StatusCode::OK
        );
        receipt
    };

    let (reopened, provider) = execution_host(home.path(), false).await;
    let before_exec = reopened.storage.expect_session(id).await;
    assert!(before_exec
        .messages
        .iter()
        .all(|message| message.role != bamboo_domain::Role::User));
    let backlog = reopened.session_inbox.inspect(id).await.unwrap();
    assert_eq!(
        backlog.pending + backlog.claimed,
        if valid_neighbor { 2 } else { 1 },
        "{backlog:?}"
    );
    let app = crate::test_http::app(reopened.clone(), crate::routes::configure_routes).await;
    let response = test::call_service(&app, resume_request(id).to_request()).await;
    let status = response.status();
    let response: Value = test::read_body_json(response).await;
    if valid_neighbor {
        if status != StatusCode::ACCEPTED {
            let observed = reopened.storage.expect_session(id).await;
            let user_messages: Vec<_> = observed
                .messages
                .iter()
                .map(|message| (&message.id, &message.role))
                .collect();
            let backlog = reopened.session_inbox.inspect(id).await.unwrap();
            panic!("neighbor startup {status} {response}, status {:?}, transcript {user_messages:?}, backlog {backlog:?}", observed.last_run_status());
        }
        tokio::time::timeout(Duration::from_secs(10), provider.entered.acquire())
            .await
            .expect("the neighboring input reached the provider")
            .unwrap()
            .forget();
    } else {
        assert_eq!(status, StatusCode::CONFLICT, "{response}");
        assert_eq!(response["error"]["code"], "root_chat_mode_conflict");
        assert_eq!(response["message_id"], receipt["message_id"]);
        assert_eq!(response["ingress_seq"], receipt["ingress_seq"]);
        assert!(provider.tool_names.lock().unwrap().is_empty());
    }
    let id_to_check =
        bamboo_domain::SessionMessageId::parse(receipt["message_id"].as_str().unwrap().to_owned())
            .unwrap();
    assert!(!reopened
        .session_inbox
        .was_admitted(id, &id_to_check)
        .await
        .unwrap());
    let backlog = reopened.session_inbox.inspect(id).await.unwrap();
    assert_eq!(backlog.pending + backlog.claimed, 0);
    let saved = reopened.storage.expect_session(id).await;
    assert!(!saved.metadata.contains_key("chat.queued_ingress.v1"));
    let user_messages: Vec<_> = saved
        .messages
        .iter()
        .filter(|message| message.role == bamboo_domain::Role::User)
        .map(|message| message.content.as_str())
        .collect();
    if valid_neighbor {
        assert_eq!(user_messages, ["Valid neighboring input"]);
        provider.release.add_permits(1);
    } else {
        assert!(user_messages.is_empty());
        assert!(saved
            .session_inbox_admission()
            .is_none_or(|cursor| cursor.is_empty()));
        assert_eq!(saved.last_run_status(), before_exec.last_run_status());
        let attempt =
            bamboo_domain::ActorDirectoryPort::inspect_actor(reopened.session_store.as_ref(), id)
                .await
                .unwrap()
                .activation
                .unwrap();
        assert_eq!(
            attempt.status,
            bamboo_domain::ActorActivationStatus::Cancelled
        );
        assert!(attempt.started_at.is_none());
        assert!(bamboo_domain::Storage::reconcile_session_runtime(
            reopened.session_store.as_ref(),
            &saved,
            chrono::Utc::now(),
            None,
            Arc::new(|_| {}),
        )
        .await
        .unwrap()
        .is_none());
    }
}

#[actix_web::test]
async fn executing_root_chat_keeps_ultra_mode_until_its_owned_terminal_checkpoint() {
    verify_pinned_root_chat(false).await;
}

#[actix_web::test]
async fn root_chat_releases_its_mode_after_an_acknowledged_terminal_provider_failure() {
    verify_pinned_root_chat(true).await;
}

async fn verify_pinned_root_chat(terminal_failure: bool) {
    let home = tempfile::tempdir().unwrap();
    let id = if terminal_failure {
        "mode-pinned-provider-failure"
    } else {
        "mode-pinned-during-execute"
    };
    let (first, provider) = execution_host(home.path(), terminal_failure).await;
    let mut root = Session::new(id, "test-model");
    root.title_generated = true;
    root.set_workspace_path_meta(home.path().canonicalize().unwrap().to_string_lossy());
    first.storage.save_session(&root).await.unwrap();
    let second = AppState::test_data(home.path()).await;
    let app = crate::test_http::app(first.clone(), crate::routes::configure_routes).await;
    let other_app = crate::test_http::app(second.clone(), crate::routes::configure_routes).await;
    let root = second.storage.expect_session(id).await;
    assert_eq!(
        test::call_service(
            &other_app,
            select_mode(id, &expectation(&root), true).to_request()
        )
        .await
        .status(),
        StatusCode::OK
    );
    let root = first.storage.expect_session(id).await;
    let mode = expectation(&root);
    let queued = test::call_service(&app, chat_request(&root, &mode).to_request()).await;
    let status = queued.status();
    let queued: Value = test::read_body_json(queued).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
    assert_eq!(queued["status"], "started");
    assert!(queued["run_id"].is_string());
    tokio::time::timeout(Duration::from_secs(10), provider.entered.acquire())
        .await
        .expect("the accepted turn reached the provider")
        .unwrap()
        .forget();
    {
        let calls = provider.tool_names.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert!(!calls[0].is_empty());
        assert!(calls[0].iter().any(|name| name == "memory"), "{calls:?}");
        assert!(
            calls[0]
                .iter()
                .all(|name| !bamboo_domain::supervisor_work_tool(name)),
            "{calls:?}"
        );
    }
    let pinned = test::call_service(&other_app, select_mode(id, &mode, false).to_request()).await;
    let status = pinned.status();
    let pinned: Value = test::read_body_json(pinned).await;
    assert_eq!(status, StatusCode::CONFLICT, "{pinned}");
    assert_eq!(pinned["error"]["code"], "root_chat_mode_pinned");
    assert_eq!(pinned["message_id"], queued["message_id"]);

    provider.release.add_permits(1);
    let outcome = if terminal_failure {
        "error"
    } else {
        "completed"
    };
    let completed = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let saved = second.storage.expect_session(id).await;
            if saved.last_run_status().as_deref() == Some(outcome)
                && saved
                    .session_inbox_admission()
                    .is_some_and(|cursor| cursor.root_chat_mode_pin.is_none())
            {
                break saved;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the owned terminal checkpoint completed");
    if terminal_failure {
        assert!(completed
            .last_run_error()
            .unwrap()
            .contains("fixture provider terminal failure"));
    }
    assert_eq!(expectation(&completed), mode);
    assert!(completed
        .session_inbox_admission()
        .unwrap()
        .root_chat_mode_pin
        .is_none());
    assert_eq!(
        test::call_service(&other_app, select_mode(id, &mode, false).to_request())
            .await
            .status(),
        StatusCode::OK
    );
    assert!(!second
        .storage
        .expect_session(id)
        .await
        .root_orchestration_only_enabled());
}
