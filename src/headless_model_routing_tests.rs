use super::*;
use crate::model_entrypoint_routing_tests::Capture;
use bamboo_infrastructure::test_support::within_secs;
use bamboo_llm::{Config, LLMProvider, ProviderRegistry};
use std::collections::HashMap;
use std::sync::Arc;

pub(super) async fn fixture(
    flag: bool,
    rejection: &str,
) -> (
    tempfile::TempDir,
    AppState,
    Arc<Capture>,
    Arc<Capture>,
    Session,
) {
    let dir = tempfile::tempdir().unwrap();
    let main = Arc::new(Capture::default());
    let secondary = Arc::new(Capture::default());
    let mut config = crate::model_entrypoint_routing_tests::config(flag, "chat-a");
    config.provider_instances.insert(
        "broken-b".into(),
        serde_json::from_value(serde_json::json!({
            "provider_type":"openai","enabled":rejection!="disabled",
        }))
        .unwrap(),
    );
    // The first Dream tick can take a configuration snapshot before the
    // synthetic providers are installed. Disable it at construction as well.
    let mut initial = Config::default();
    *initial.memory_mut() = config.memory().clone();
    let state = AppState::new_with_provider_and_memory_store(
        dir.path().to_path_buf(),
        initial,
        main.clone(),
        bamboo_memory::memory_store::MemoryStore::new(dir.path().join("jiandu")),
    )
    .await
    .unwrap();
    *state.config.write().await = config;
    let registry = ProviderRegistry::new(
        HashMap::from([
            ("chat-a".into(), main.clone() as Arc<dyn LLMProvider>),
            ("broken-b".into(), secondary.clone() as Arc<dyn LLMProvider>),
        ]),
        "chat-a".into(),
    );
    registry.set_runtime_models(HashMap::from([
        ("chat-a".into(), vec!["main-a".into(), "cheap".into()]),
        ("broken-b".into(), vec!["main-a".into(), "model-b".into()]),
    ]));
    state.provider_registry.replace_with(registry);
    let mut session = Session::new("synthetic-resume", "main-a");
    bamboo_engine::session_app::provider_model::persist_model_ref(
        &mut session,
        &bamboo_domain::ProviderModelRef::new("chat-a", "main-a"),
    );
    session.add_message(Message::user("Previous synthetic input"));
    state.storage.save_session(&session).await.unwrap();
    state.session_store.save_session(&session).await.unwrap();
    (dir, state, main, secondary, session)
}

fn args(dir: &std::path::Path, provider: Option<String>) -> HeadlessArgs {
    HeadlessArgs {
        prompt: "New synthetic input".into(),
        session: Some("synthetic-resume".into()),
        model: None,
        workspace: None,
        project_id: None,
        data_dir: dir.to_path_buf(),
        permission_mode: None,
        stream_json: true,
        reasoning_effort: None,
        skill_mode: None,
        provider,
        timeout_secs: Some(3),
        protect_workspace_originals: None,
        artifacts_dir: None,
        recovery_dir: None,
        recovery_roots: Vec::new(),
    }
}

#[tokio::test]
async fn shared_run_keeps_metrics_live_until_host_shutdown_drains_the_writer() {
    let (dir, state, _, _, _) = fixture(true, "missing-model").await;
    let state = web::Data::new(state);
    let (_, outcome) = execute(
        args(dir.path(), Some("unknown-provider".into())),
        Some(state.clone()),
        OutputMode::Json,
        &RunControl::default(),
    )
    .await;
    assert!(outcome.is_err());

    // A failed invocation must leave the shared Host usable by its next caller.
    let metrics = &state.metrics_service;
    let collector = metrics.collector();
    let now = chrono::Utc::now();
    collector.session_started("next", "model", now);
    metrics
        .reconcile_startup_sessions([], &["next".to_owned()])
        .await
        .unwrap();
    let db = rusqlite::Connection::open(dir.path().join("metrics.db")).unwrap();
    let status = || {
        db.query_row(
            "SELECT status FROM session_metrics WHERE session_id = 'next'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap()
    };
    assert_eq!(status(), "running");
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    collector.session_completed("next", bamboo_metrics::SessionStatus::Cancelled, now);
    let mut shutdown = Box::pin(state.shutdown());
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut shutdown)
            .await
            .is_err()
    );
    assert_eq!(status(), "running");
    db.execute_batch("COMMIT").unwrap();
    shutdown.await;
    assert_eq!(status(), "cancelled");
}

fn read_report(dir: &std::path::Path) -> serde_json::Value {
    let raw = std::fs::read_to_string(dir.join("artifacts/run.json")).unwrap();
    for private in [
        "New synthetic input",
        "Synthetic completion",
        "private-output",
        "private-flag",
    ] {
        assert!(!raw.contains(private));
    }
    serde_json::from_str(&raw).unwrap()
}

#[tokio::test]
async fn unavailable_implicit_provider_never_dispatches_or_exposes_the_routing_key() {
    let (dir, state, main, secondary, _) = fixture(true, "disabled").await;
    state.config.write().await.default_provider_instance = Some("private-flag".into());
    let mut request = args(dir.path(), None);
    request.session = None;
    request.artifacts_dir = Some(dir.path().join("artifacts"));
    let error = run_with_state(request, state).await.unwrap_err();
    assert!(error.contains("bamboo init"), "{error}");
    assert!(!error.contains("private-flag"));
    assert!(main.calls.lock().unwrap().is_empty());
    assert!(secondary.calls.lock().unwrap().is_empty());
    let report = read_report(dir.path());
    assert_eq!(report["failure"]["kind"], "model_resolution_error");
    assert!(report["session_id"].is_null());
}

#[tokio::test]
async fn artifact_records_early_and_admitted_failures_without_prompt_or_flags() {
    for early in [true, false] {
        let (dir, state, main, _, _) = fixture(true, "missing-model").await;
        let mut request = args(dir.path(), early.then(|| "private-flag".into()));
        request.artifacts_dir = Some(dir.path().join("artifacts"));
        request.reasoning_effort = Some("private-flag".into());
        assert!(run_with_state(request, state).await.is_err());
        let report = read_report(dir.path());
        assert_eq!(report["status"], "error");
        assert_eq!(
            report["stage"],
            if early {
                "model_resolution"
            } else {
                "prompt_admission"
            }
        );
        assert_eq!(
            report["failure"]["kind"],
            if early {
                "model_resolution_error"
            } else {
                "prompt_error"
            }
        );
        assert!(report["first_model_activity"].is_null());
        assert_eq!(report["session_id"].is_null(), early);
        assert!(main.calls.lock().unwrap().is_empty());
    }
}

#[derive(Default)]
struct Interrupted(std::sync::atomic::AtomicUsize);

#[async_trait::async_trait]
impl LLMProvider for Interrupted {
    async fn chat_stream(
        &self,
        _: &[Message],
        _: &[bamboo_agent_core::ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<bamboo_llm::LLMStream, bamboo_llm::LLMError> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Box::pin(futures::stream::iter([
            Ok(bamboo_llm::LLMChunk::Token("private-output".into())),
            Err(bamboo_llm::LLMError::Stream(
                "Chat Completions stream ended before a protocol terminal event".into(),
            )),
        ])))
    }
}

#[tokio::test]
async fn interrupted_stream_records_failure_without_replaying_partial_output() {
    let (dir, state, _, _, _) = fixture(true, "missing-model").await;
    let interrupted = Arc::new(Interrupted::default());
    let registry = ProviderRegistry::new(
        [("chat-a".into(), interrupted.clone() as Arc<dyn LLMProvider>)].into(),
        "chat-a".into(),
    );
    registry.set_runtime_models([("chat-a".into(), vec!["main-a".into()])].into());
    state.provider_registry.replace_with(registry);
    let mut request = args(dir.path(), None);
    request.artifacts_dir = Some(dir.path().join("artifacts"));
    request.timeout_secs = Some(15);
    let result = within_secs(20, run_with_state(request, state)).await;
    assert!(result.is_err(), "{result:?}");
    let report = read_report(dir.path());
    assert_eq!(report["status"], "error");
    assert_eq!(report["stage"], "agent");
    assert_eq!(report["failure"]["kind"], "incomplete_stream", "{result:?}");
    assert_eq!(report["first_model_activity"]["kind"], "text");
    assert_eq!(interrupted.0.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[tokio::test]
async fn entrypoint_routing_headless_provider_only_rejects_bad_target_before_parent_pin_or_prompt_mutation(
) {
    let mut outcomes = Vec::new();
    for flag in [false, true] {
        for rejection in ["unknown", "disabled", "missing-model"] {
            let (dir, state, main, secondary, original) = fixture(flag, rejection).await;
            let storage = state.storage.clone();
            let provider = if rejection == "unknown" {
                "unknown-b"
            } else {
                "broken-b"
            };
            let result = within_secs(
                5,
                run_with_state(args(dir.path(), Some(provider.into())), state),
            )
            .await;
            let calls = main.calls.lock().unwrap().clone();
            let secondary_calls = secondary.calls.lock().unwrap().clone();
            let saved = storage.expect_session(&original.id).await;
            outcomes.push(serde_json::json!({"flag":flag,"rejection":rejection,"resultError":result.err(),
                "mainCalls":calls,"selectedCalls":secondary_calls,"newMessages":saved.messages.len().saturating_sub(original.messages.len())}));
        }
    }
    assert!(
        outcomes.iter().all(|row| !row["resultError"].is_null()
            && row["mainCalls"].as_array().unwrap().is_empty()
            && row["selectedCalls"].as_array().unwrap().is_empty()
            && row["newMessages"] == 0),
        "{outcomes:#?}"
    );
}

#[tokio::test]
async fn entrypoint_routing_headless_unset_override_keeps_legitimate_parent_inheritance() {
    let (dir, state, main, _, _) = fixture(true, "missing-model").await;
    let mut request = args(dir.path(), None);
    request.timeout_secs = None;
    request.artifacts_dir = Some(dir.path().join("artifacts"));
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        run_with_state(request, state),
    )
    .await
    .expect("synthetic headless consumer must finish");
    assert!(result.is_ok(), "{result:?}");
    let report = read_report(dir.path());
    assert_eq!(report["status"], "finished");
    assert!(report["failure"].is_null());
    assert!(report["run_id"].is_string());
    assert_eq!(report["first_model_activity"]["kind"], "text");
    assert_eq!(
        main.calls
            .lock()
            .unwrap()
            .iter()
            .map(|(model, _, _)| model.as_str())
            .collect::<Vec<_>>(),
        vec!["main-a"]
    );
}

#[tokio::test]
async fn entrypoint_routing_headless_resume_keeps_original_account_when_default_changes() {
    let mut outcomes = Vec::new();
    for flag in [false, true] {
        let (dir, state, original_provider, new_default, mut original) =
            fixture(flag, "missing-model").await;
        original.title_generated = true;
        state.storage.save_session(&original).await.unwrap();
        state.session_store.save_session(&original).await.unwrap();
        {
            let mut config = state.config.write().await;
            config.default_provider_instance = Some("broken-b".into());
            let instance = config.provider_instances.get_mut("broken-b").unwrap();
            instance.model = Some("main-a".into());
            instance
                .extra
                .insert("runtime_models".into(), serde_json::json!(["main-a"]));
        }
        let storage = state.storage.clone();
        let mut request = args(dir.path(), None);
        request.timeout_secs = Some(10);
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            run_with_state(request, state),
        )
        .await
        .expect("synthetic headless consumer must finish");
        let old_calls = original_provider.calls.lock().unwrap().clone();
        let new_calls = new_default.calls.lock().unwrap().clone();
        let saved = storage.expect_session(&original.id).await;
        let provider =
            bamboo_engine::session_app::provider_model::session_effective_model_ref(&saved)
                .map(|target| target.provider);
        outcomes.push((flag, outcome, old_calls, new_calls, provider));
    }
    assert!(
        outcomes.iter().all(
            |(_, outcome, old_calls, new_calls, provider)| outcome.is_ok()
                && old_calls
                    .iter()
                    .any(|(model, purpose, _)| model == "main-a" && purpose == "agent_loop")
                && new_calls.is_empty()
                && provider.as_deref() == Some("chat-a")
        ),
        "resuming must retain the original account for both flag values: {outcomes:?}"
    );
}

#[tokio::test]
async fn entrypoint_routing_headless_missing_model_uses_saved_account_default() {
    let mut outcomes = Vec::new();
    for flag in [false, true] {
        let (dir, state, original_provider, new_default, mut original) =
            fixture(flag, "missing-model").await;
        original.title_generated = true;
        original.model = "unknown".into();
        original.model_ref = None;
        original.set_provider_name("chat-a");
        state.storage.save_session(&original).await.unwrap();
        state.session_store.save_session(&original).await.unwrap();
        {
            let mut config = state.config.write().await;
            config.default_provider_instance = Some("broken-b".into());
            let instance = config.provider_instances.get_mut("broken-b").unwrap();
            instance.model = Some("main-a".into());
            instance
                .extra
                .insert("runtime_models".into(), serde_json::json!(["main-a"]));
        }
        let storage = state.storage.clone();
        let mut request = args(dir.path(), None);
        request.timeout_secs = Some(10);
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            run_with_state(request, state),
        )
        .await
        .expect("synthetic headless consumer must finish");
        let old_calls = original_provider.calls.lock().unwrap().clone();
        let new_calls = new_default.calls.lock().unwrap().clone();
        let saved = storage.expect_session(&original.id).await;
        let provider =
            bamboo_engine::session_app::provider_model::session_effective_model_ref(&saved)
                .map(|target| target.provider);
        outcomes.push((flag, outcome, old_calls, new_calls, provider));
    }
    assert!(
        outcomes.iter().all(
            |(_, outcome, old_calls, new_calls, provider)| outcome.is_ok()
                && old_calls
                    .iter()
                    .any(|(model, purpose, _)| model == "main-a" && purpose == "agent_loop")
                && new_calls.is_empty()
                && provider.as_deref() == Some("chat-a")
        ),
        "resuming must retain the original account for both flag values: {outcomes:?}"
    );
}

#[tokio::test]
async fn entrypoint_routing_headless_host_uses_configured_vision_role() {
    let mut outcomes = Vec::new();
    for flag in [false, true] {
        let server = crate::model_entrypoint_routing_tests::vision_server(200).await;
        let (dir, state, main, _, mut original) = fixture(flag, "missing-model").await;
        *state.config.write().await =
            crate::model_entrypoint_routing_tests::legacy_config(flag, &server.uri());
        original.title_generated = true;
        let image = Message::user_with_parts(
            "Inspect synthetic pixel",
            vec![bamboo_domain::MessagePart::ImageUrl {
                image_url: bamboo_domain::ImageUrlRef {
                    url: crate::model_entrypoint_routing_tests::PIXEL.into(),
                    detail: None,
                },
            }],
        );
        let original_image = image.clone();
        original.add_message(image);
        state.storage.save_session(&original).await.unwrap();
        state.session_store.save_session(&original).await.unwrap();
        let storage = state.storage.clone();
        let mut request = args(dir.path(), None);
        request.timeout_secs = Some(10);
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            run_with_state(request, state),
        )
        .await
        .expect("synthetic Host consumer must finish");
        let calls = main.calls.lock().unwrap().clone();
        let requests = server.received_requests().await.unwrap();
        let b_saw_pixel = requests.iter().any(|request| {
            request
                .body_json::<serde_json::Value>()
                .ok()
                .is_some_and(|body| body["model"] == "vision-b")
                && String::from_utf8_lossy(&request.body)
                    .contains(crate::model_entrypoint_routing_tests::PIXEL)
        });
        let b_models = crate::model_entrypoint_routing_tests::chat_completion_requests(&requests)
            .map(|request| request.body_json::<serde_json::Value>().unwrap()["model"].clone())
            .collect::<Vec<_>>();
        let saved = storage.expect_session(&original.id).await;
        let preserved = saved
            .messages
            .iter()
            .find(|message| message.id == original_image.id)
            .is_some_and(|message| message.content_parts == original_image.content_parts);
        outcomes.push((flag, outcome, calls, b_models, b_saw_pixel, preserved));
    }
    assert!(
        outcomes.iter().all(
            |(_, outcome, calls, b_models, b_saw_pixel, preserved)| outcome.is_ok()
                && calls
                    .iter()
                    .any(|(model, purpose, images)| model == "main-a"
                        && purpose == "agent_loop"
                        && !images)
                && calls.iter().all(|(_, _, images)| !images)
                && b_models.iter().any(|model| model == "vision-b")
                && *b_saw_pixel
                && *preserved
        ),
        "Host fallback must use its configured Vision account: {outcomes:?}"
    );
}

#[tokio::test]
async fn entrypoint_routing_headless_invalid_saved_ref_refuses_before_prompt_or_dispatch() {
    let mut outcomes = Vec::new();
    for flag in [false, true] {
        let (dir, state, original_provider, new_default, mut original) =
            fixture(flag, "missing-model").await;
        original.title_generated = true;
        original.model = "unknown".into();
        original.model_ref = Some(bamboo_domain::ProviderModelRef::new("chat-a", "unknown"));
        original.set_provider_name("chat-a");
        state.storage.save_session(&original).await.unwrap();
        state.session_store.save_session(&original).await.unwrap();
        {
            let mut config = state.config.write().await;
            config.default_provider_instance = Some("broken-b".into());
            config.defaults.as_mut().unwrap().chat =
                bamboo_domain::ProviderModelRef::new("broken-b", "main-a");
            config
                .provider_instances
                .get_mut("chat-a")
                .unwrap()
                .extra
                .remove("runtime_models");
            let new_instance = config.provider_instances.get_mut("broken-b").unwrap();
            new_instance.model = Some("main-a".into());
            new_instance
                .extra
                .insert("runtime_models".into(), serde_json::json!(["main-a"]));
        }
        let registry = ProviderRegistry::new(
            HashMap::from([
                (
                    "chat-a".into(),
                    original_provider.clone() as Arc<dyn LLMProvider>,
                ),
                (
                    "broken-b".into(),
                    new_default.clone() as Arc<dyn LLMProvider>,
                ),
            ]),
            "broken-b".into(),
        );
        // An unmanaged embedded registry with no model table must not make an
        // explicit unknown structured reference silently fall back to B.
        state.provider_registry.replace_with(registry);
        let storage = state.storage.clone();
        let mut request = args(dir.path(), None);
        request.timeout_secs = Some(10);
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            run_with_state(request, state),
        )
        .await
        .expect("synthetic invalid-ref consumer must finish");
        let old_calls = original_provider.calls.lock().unwrap().clone();
        let new_calls = new_default.calls.lock().unwrap().clone();
        let saved = storage.expect_session(&original.id).await;
        outcomes.push((
            flag,
            outcome,
            old_calls,
            new_calls,
            saved.messages.len(),
            original.messages.len(),
        ));
    }
    assert!(
        outcomes.iter().all(
            |(_, outcome, old_calls, new_calls, saved_len, original_len)| outcome
                .as_ref()
                .err()
                .is_some_and(
                    |error| error.contains("invalid headless inherited provider/model reference")
                )
                && old_calls.is_empty()
                && new_calls.is_empty()
                && saved_len == original_len
        ),
        "invalid saved refs must stop before prompt or provider dispatch: {outcomes:?}"
    );
}

#[tokio::test]
async fn headless_skips_only_the_same_store_mirror() {
    let (_dir, mut state, _, _, _) = fixture(true, "missing-model").await;
    assert!(!separate_session_index(&state));
    let mut fresh = Session::new(uuid::Uuid::new_v4().to_string(), String::new());
    fresh.add_message(Message::user("one commit"));
    state.storage.save_session(&fresh).await.unwrap();
    let saved = state.session_store.expect_session(&fresh.id).await;
    assert_eq!(saved.messages.last().unwrap().content, "one commit");
    let (_other, second, _, _, _) = fixture(true, "missing-model").await;
    state.storage = second.storage.clone();
    assert!(separate_session_index(&state));
    assert!(state
        .storage
        .load_session(&fresh.id)
        .await
        .unwrap()
        .is_none());
    second.shutdown().await;
    state.shutdown().await;
}

#[tokio::test]
async fn headless_new_root_preserves_the_validated_skill_workspace() {
    let (dir, state, _, _, _) = fixture(true, "missing-model").await;
    let workspace = dir.path().canonicalize().unwrap().join("skill-workspace");
    std::fs::create_dir(&workspace).unwrap();
    let mut request = args(dir.path(), None);
    request.session = None;
    request.workspace = Some(workspace.clone());
    request.prompt = "How do I install an MCP server in Bamboo?".into();
    request.timeout_secs = Some(30);
    let state = web::Data::new(state);
    let (terminal, result) = execute(
        request,
        Some(state.clone()),
        OutputMode::Json,
        &RunControl::default(),
    )
    .await;
    result.unwrap();
    let saved = state
        .storage
        .expect_session(&terminal.session_id.unwrap())
        .await;
    assert_eq!(
        saved.workspace_path_meta(),
        Some(bamboo_config::paths::path_to_display_string(&workspace))
    );
}
