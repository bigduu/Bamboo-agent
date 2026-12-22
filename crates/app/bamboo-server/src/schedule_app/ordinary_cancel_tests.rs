use super::*;
use actix_web::{http::StatusCode, test, web, App};
use bamboo_agent_core::tools::{Tool, ToolCtx};
use bamboo_agent_core::{Session, ToolSchema};
use bamboo_domain::{OverlapPolicy, ScheduleTrigger};
use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream};
use futures::StreamExt;
use serde_json::{json, Value};
use tokio::sync::oneshot;

use crate::app_state::planned_update::{HostUpdatePreparation, HostUpdateReadiness};
use crate::schedule_app::{ScheduleEntry, ScheduleTasksTool};

struct HeldCall {
    release: oneshot::Sender<()>,
    saw_prior_answer: bool,
}

struct HeldProvider(mpsc::UnboundedSender<HeldCall>);

#[async_trait::async_trait]
impl LLMProvider for HeldProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        let (release, wait) = oneshot::channel();
        self.0
            .send(HeldCall {
                release,
                saw_prior_answer: messages
                    .iter()
                    .any(|m| m.role == Role::Assistant && m.content.contains("Scheduled response")),
            })
            .map_err(|_| LLMError::Api("fixture stopped listening for provider calls".into()))?;
        let first = futures::stream::once(async {
            wait.await
                .map_err(|_| LLMError::Api("fixture dropped provider release".into()))?;
            Ok(LLMChunk::Token("Scheduled response".into()))
        });
        Ok(Box::pin(
            first.chain(futures::stream::iter([Ok(LLMChunk::Done)])),
        ))
    }
}

async fn managed_schedule(
    directory: &tempfile::TempDir,
) -> (web::Data<crate::AppState>, ScheduleEntry) {
    let state = web::Data::new(
        crate::AppState::new_for_managed_update(directory.path().to_path_buf())
            .await
            .unwrap(),
    );
    state.wait_for_boot_reconcile_services().await;
    state.config.write().await.features.provider_model_ref = false;
    let schedule = state
        .schedule_store
        .create_schedule(
            "Manual schedule during update".into(),
            ScheduleTrigger::legacy_interval(3600, None),
            false,
            ScheduleRunConfig {
                model: Some("inert-schedule-model".into()),
                auto_execute: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    (state, schedule)
}

async fn prepare_managed_update(state: &crate::AppState) -> HostUpdatePreparation {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut preparation = loop {
            match state.begin_update(true).await {
                Ok(preparation) => break preparation,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("could not begin managed update: {error}"),
            }
        };
        while !matches!(
            preparation.observe().await.unwrap(),
            HostUpdateReadiness::Ready
        ) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        preparation
    })
    .await
    .expect("an idle managed Host can prepare for an update")
}

#[tokio::test]
async fn managed_update_fixture_waits_for_schedule_admission() {
    let directory = tempfile::tempdir().unwrap();
    let (state, _) = managed_schedule(&directory).await;
    let dispatch = state
        .schedule_manager
        .update_admission()
        .enter()
        .await
        .unwrap();
    let busy = state
        .begin_update(true)
        .await
        .err()
        .expect("a held Schedule admission prevents preparation");
    assert_eq!(busy.kind(), std::io::ErrorKind::WouldBlock);

    let mut preparing = Box::pin(prepare_managed_update(&state));
    assert!(futures::poll!(&mut preparing).is_pending());
    drop(dispatch);
    let mut prepared = preparing.await;
    assert!(matches!(
        prepared.observe().await.unwrap(),
        HostUpdateReadiness::Ready
    ));
    drop(prepared);
    state.shutdown().await;
}

#[tokio::test]
async fn run_now_does_not_persist_an_occurrence_after_update_commit() {
    let directory = tempfile::tempdir().unwrap();
    let (state, schedule) = managed_schedule(&directory).await;
    let caller = Session::new("managed-scheduler-caller", "fixture");
    state.storage.save_session(&caller).await.unwrap();
    let tool = ScheduleTasksTool::new(
        state.schedule_store.clone(),
        state.schedule_manager.clone(),
        state.session_store.clone(),
        state.storage.clone(),
        state.config.clone(),
        state.project_store.clone(),
        state.workspace_resolver.clone(),
    );
    let before = tokio::fs::read(state.schedule_store.index_path())
        .await
        .unwrap();
    let mut preparation = prepare_managed_update(&state).await;
    preparation.commit(|_| Ok(())).await.unwrap();

    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let request = test::TestRequest::post()
        .uri(&format!("/api/v1/schedules/{}/run", schedule.id))
        .to_request();
    let response = test::call_service(&app, request).await;
    let status = response.status();
    let mut ctx = ToolCtx::none("managed-schedule-run-now");
    ctx.session_id = Some(caller.id.as_str().into());
    let tool_error = tool
        .invoke(
            json!({"action": "run_now", "schedule_id": schedule.id}),
            ctx,
        )
        .await
        .expect_err("the scheduler tool refuses the same update admission");
    let records = state
        .schedule_store
        .list_run_records_for_schedule(&schedule.id)
        .await;
    let after = tokio::fs::read(state.schedule_store.index_path())
        .await
        .unwrap();
    let run_statuses: Vec<_> = records.iter().map(|run| run.status).collect();
    assert!(
        records.is_empty() && after == before,
        "Run now returned {status} and left run statuses {run_statuses:?}"
    );
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = test::read_body_json(response).await;
    assert_eq!(body["error"]["code"], "schedule_admission_paused");
    assert!(tool_error
        .to_string()
        .contains("paused for a managed update"));
    drop(preparation);
    state.shutdown().await;
}

#[tokio::test]
async fn pending_manual_run_is_admitted_once_when_update_preparation_aborts() {
    let directory = tempfile::tempdir().unwrap();
    let (state, schedule) = managed_schedule(&directory).await;
    let preparation = prepare_managed_update(&state).await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let request = test::TestRequest::post()
        .uri(&format!("/api/v1/schedules/{}/run", schedule.id))
        .to_request();
    let mut run_now = Box::pin(test::call_service(&app, request));
    assert!(futures::poll!(&mut run_now).is_pending());
    assert!(state
        .schedule_store
        .list_run_records_for_schedule(&schedule.id)
        .await
        .is_empty());
    drop(preparation);

    let response = tokio::time::timeout(Duration::from_secs(30), run_now)
        .await
        .expect("Run now resumes after update preparation aborts");
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = test::read_body_json(response).await;
    assert_eq!(body["schedule_id"], schedule.id);
    let run_id = body["run_id"].as_str().unwrap();
    let record = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let record = state.schedule_store.get_run_record(run_id).await.unwrap();
            if record.status.is_terminal() {
                break record;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the normal worker settles the occurrence");
    assert_eq!(record.status, ScheduleRunStatus::Success, "{record:?}");
    let session_id = record.session_id.as_deref().unwrap();
    assert!(state
        .storage
        .load_session(session_id)
        .await
        .unwrap()
        .is_some());
    assert_eq!(
        state
            .schedule_store
            .list_run_records_for_schedule(&schedule.id)
            .await
            .len(),
        1
    );
    state.shutdown().await;
}

#[tokio::test]
async fn a_manual_run_handoff_survives_its_caller_only_after_admission() {
    let directory = tempfile::tempdir().unwrap();
    let schedule_store = Arc::new(
        ScheduleStore::new(directory.path().to_path_buf())
            .await
            .unwrap(),
    );
    let schedule = schedule_store
        .create_schedule(
            "Manual submission ownership".into(),
            ScheduleTrigger::legacy_interval(3600, None),
            false,
            ScheduleRunConfig::default(),
        )
        .await
        .unwrap();
    let (manager, queue_owner, mut rx) = manual_queue(schedule_store);
    let submit =
        || Box::pin(manager.submit_run_now(schedule.id.clone(), schedule.run_config.clone()));
    let try_update = || {
        manager
            .update_admission()
            .try_hold("dispatch in progress", "already dispatched")
    };
    let admission_hold = try_update().unwrap();
    let mut waiting = submit();
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(waiting);
    assert_eq!(queue_owner.capacity(), 1);
    drop(admission_hold);

    // This test runs on the current-thread runtime. The first poll acquires
    // admission, then yields before the owned task can write the claim.
    let mut admitted = submit();
    assert!(futures::poll!(&mut admitted).is_pending());
    let error = try_update().err().expect("the handoff owns admission");
    assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
    drop(admitted);

    let job = tokio::time::timeout(Duration::from_secs(30), rx.recv())
        .await
        .expect("the owned handoff reaches the worker queue")
        .unwrap()
        .job;
    assert_eq!(job.schedule_id, schedule.id);
    let reopened = ScheduleStore::new(directory.path().to_path_buf())
        .await
        .unwrap();
    let records = reopened.list_run_records_for_schedule(&schedule.id).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].run_id, job.run_id);
    assert_eq!(records[0].status, ScheduleRunStatus::Queued);
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

fn manual_queue(
    store: Arc<ScheduleStore>,
) -> (
    ScheduleManager,
    mpsc::Sender<QueuedScheduleRun>,
    mpsc::Receiver<QueuedScheduleRun>,
) {
    let (tx, rx) = mpsc::channel(1);
    let manager = ScheduleManager {
        tx: tx.downgrade(),
        shutdown: Default::default(),
        schedule_store: store,
        update_admission: Default::default(),
        scheduled_workflows: Default::default(),
        ordinary_run_owners: Default::default(),
        agent_runners: Default::default(),
        native_execution: None,
        guard_progress: Default::default(),
    };
    (manager, tx, rx)
}

#[tokio::test]
async fn a_lost_scheduled_workflow_handoff_remains_unconfirmed_for_update() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(
        ScheduleStore::new(directory.path().to_path_buf())
            .await
            .unwrap(),
    );
    let schedule = store
        .create_schedule(
            "Workflow with a lost handoff".into(),
            ScheduleTrigger::Once {
                at: Utc::now() + chrono::Duration::hours(1),
            },
            false,
            serde_json::from_value(json!({
                "auto_execute": true,
                "workflow_target": {"workflow_id": "fixture", "revision": 1, "args": {}}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    // A caller may already have persisted its Workflow claim when the worker
    // closes. This handoff still counts as unconfirmed for a managed update.
    for host_stopped in [false, true] {
        let (closed, _sender, worker) = manual_queue(store.clone());
        let claim = store
            .create_run_now_if_config(&schedule.id, &schedule.run_config)
            .await
            .unwrap()
            .unwrap();
        if host_stopped {
            closed.shutdown.cancel();
        } else {
            drop(worker);
        }
        assert!(closed.enqueue_run_now(claim.into()).await.is_err());
        assert_eq!(
            closed
                .try_hold_for_planned_update()
                .err()
                .expect("a lost preclaimed Workflow must block the planned update")
                .kind(),
            std::io::ErrorKind::Unsupported,
        );
    }

    let (manager, _queue_owner, mut rx) = manual_queue(store);
    let run = manager
        .submit_run_now(schedule.id, schedule.run_config)
        .await
        .unwrap()
        .unwrap();
    let queued = rx.recv().await.unwrap();
    assert_eq!(queued.job.run_id, run.run_id);
    assert_eq!(
        manager.try_hold_for_planned_update().err().unwrap().kind(),
        std::io::ErrorKind::WouldBlock
    );
    drop(queued);
    assert_eq!(
        manager.try_hold_for_planned_update().err().unwrap().kind(),
        std::io::ErrorKind::Unsupported
    );
}

#[tokio::test]
async fn closed_worker_queue_discards_only_the_unsubmitted_manual_occurrence() {
    let directory = tempfile::tempdir().unwrap();
    let schedule_store = Arc::new(
        ScheduleStore::new(directory.path().to_path_buf())
            .await
            .unwrap(),
    );
    let schedule = schedule_store
        .create_schedule(
            "Manual queue failure".into(),
            ScheduleTrigger::legacy_interval(3600, None),
            false,
            ScheduleRunConfig::default(),
        )
        .await
        .unwrap();
    let earlier = schedule_store
        .create_run_now(&schedule.id)
        .await
        .unwrap()
        .unwrap();
    let saved_key = "legacy-schedule-key";
    let index_path = schedule_store.index_path().to_path_buf();
    drop(schedule_store);
    let mut index: Value =
        serde_json::from_slice(&tokio::fs::read(&index_path).await.unwrap()).unwrap();
    let schedules = index["schedules"].as_object_mut().unwrap();
    let saved_schedule = schedules.remove(&schedule.id).unwrap();
    schedules.insert(saved_key.into(), saved_schedule);
    tokio::fs::write(&index_path, serde_json::to_vec(&index).unwrap())
        .await
        .unwrap();
    let schedule_store = Arc::new(
        ScheduleStore::new(directory.path().to_path_buf())
            .await
            .unwrap(),
    );
    let (manager, _queue_owner, rx) = manual_queue(schedule_store);
    let mut request =
        Box::pin(manager.submit_run_now(saved_key.into(), schedule.run_config.clone()));
    assert!(futures::poll!(&mut request).is_pending());
    drop(rx);
    assert!(matches!(
        request.await,
        Err(ScheduleSubmissionError::QueueClosed)
    ));
    assert!(manager
        .update_admission()
        .try_hold("dispatch in progress", "already dispatched")
        .is_ok());
    let reopened = ScheduleStore::new(directory.path().to_path_buf())
        .await
        .unwrap();
    let records = reopened.list_run_records_for_schedule(&schedule.id).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].run_id, earlier.run_id);
    assert_eq!(records[0].status, ScheduleRunStatus::Queued);
    let current = reopened.get_schedule(saved_key).await.unwrap();
    assert_eq!(current.state, schedule.state);
}

async fn held_schedule(
    directory: &tempfile::TempDir,
    isolated_context: bool,
) -> (
    web::Data<crate::AppState>,
    ScheduleEntry,
    mpsc::UnboundedReceiver<HeldCall>,
) {
    let (provider_calls, provider_entered) = mpsc::unbounded_channel();
    let mut config = bamboo_llm::Config::default();
    config.features.provider_model_ref = false;
    config
        .memory_mut()
        .get_or_insert_with(Default::default)
        .auto_dream_enabled = false;
    let state = web::Data::new(
        crate::AppState::new_with_provider(
            directory.path().to_path_buf(),
            config,
            Arc::new(HeldProvider(provider_calls)),
        )
        .await
        .unwrap(),
    );
    let schedule = state
        .schedule_store
        .create_schedule_with_definition(
            "Held ordinary schedule".into(),
            true,
            ScheduleRunConfig {
                task_message: Some("Give a short confirmation".into()),
                model: Some("held-schedule-model".into()),
                isolated_context,
                auto_execute: true,
                ..Default::default()
            },
            crate::schedule_app::store::ScheduleDefinitionChanges {
                trigger: Some(ScheduleTrigger::legacy_interval(3600, None)),
                overlap_policy: Some(OverlapPolicy::Allow),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    (state, schedule, provider_entered)
}

async fn submit(state: &crate::AppState, schedule: &ScheduleEntry) -> String {
    state
        .schedule_manager
        .submit_run_now(schedule.id.clone(), schedule.run_config.clone())
        .await
        .unwrap()
        .unwrap()
        .run_id
}

async fn settled(state: &crate::AppState, run_id: &str) -> bamboo_domain::ScheduleRunRecord {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let record = state.schedule_store.get_run_record(run_id).await.unwrap();
            if record.status.is_terminal() {
                return record;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("schedule occurrence must settle")
}

#[tokio::test]
async fn restart_releases_an_interrupted_shared_turn_but_preserves_native_waits() {
    use super::super::store::ChatTarget;
    let home = tempfile::tempdir().unwrap();
    let (state, _) = managed_schedule(&home).await;
    let dir = tempfile::tempdir().unwrap();
    let store = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
    let config = ScheduleRunConfig {
        task_message: Some("check".into()),
        auto_execute: true,
        ..Default::default()
    };
    let mut jobs = Vec::new();
    for suspended in [false, true] {
        let entry = store
            .create_schedule(
                "same title".into(),
                ScheduleTrigger::legacy_interval(3600, None),
                true,
                config.clone(),
            )
            .await
            .unwrap();
        let job: ScheduleRunJob = store
            .create_run_now_if_config(&entry.id, &config)
            .await
            .unwrap()
            .unwrap()
            .into();
        store
            .mark_run_started(&entry.id, &job.run_id)
            .await
            .unwrap();
        let mut session = super::super::session_factory::create_schedule_session(
            &job,
            "model",
            "system",
            "base",
            None,
            None,
            &state.workspace_resolver,
        );
        if suspended {
            session
                .metadata
                .insert("runtime.suspend_reason".into(), "background".into());
        }
        state.storage.save_session(&session).await.unwrap();
        store
            .bind_chat_run_session(&job, &session, true, true, None)
            .await
            .unwrap();
        jobs.push(job);
    }
    let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
    recover_shared_chats(&reopened, &state.persistence).await;
    let interrupted = reopened.get_run_record(&jobs[0].run_id).await.unwrap();
    assert_eq!(interrupted.status, ScheduleRunStatus::Failed);
    assert!(matches!(
        reopened.chat_target(&jobs[0].schedule_id, &config).await,
        ChatTarget::Shared(None)
    ));
    assert!(matches!(
        reopened.chat_target(&jobs[1].schedule_id, &config).await,
        ChatTarget::Busy
    ));
    let isolated = ScheduleRunConfig {
        isolated_context: true,
        ..config
    };
    reopened
        .patch_schedule(
            &jobs[1].schedule_id,
            None,
            None,
            None,
            Some(isolated.clone()),
        )
        .await
        .unwrap();
    assert!(matches!(
        reopened.chat_target(&jobs[1].schedule_id, &isolated).await,
        ChatTarget::Fresh
    ));
    state.shutdown().await;
}

#[tokio::test]
async fn recurring_chat_preserves_turns_and_skips_overlap_even_with_allow() {
    let directory = tempfile::tempdir().unwrap();
    let (state, schedule, mut calls) = held_schedule(&directory, false).await;
    let mut records = Vec::new();
    for round in 0..2 {
        let run = submit(&state, &schedule).await;
        let HeldCall {
            release,
            saw_prior_answer,
        } = tokio::select! {
            call = calls.recv() => call.expect("scheduled provider must remain available"),
            record = settled(&state, &run) => {
                panic!("round {round} ended before provider call: {record:?}")
            }
            _ = tokio::time::sleep(Duration::from_secs(25)) => {
                let record = state.schedule_store.get_run_record(&run).await;
                panic!("round {round} did not reach provider: {record:?}")
            }
        };
        assert_eq!(
            saw_prior_answer,
            round == 1,
            "only the second request includes the first response"
        );
        let live = state.schedule_store.get_run_record(&run).await.unwrap();
        let id = live.session_id.as_ref().unwrap();
        let finalized = state.agent_runners.read().await[id].wait_for_exact_finalization();
        if round == 0 {
            let overlap = submit(&state, &schedule).await;
            let skipped = settled(&state, &overlap).await;
            assert_eq!(skipped.status, ScheduleRunStatus::Skipped);
            assert!(skipped.session_id.is_none() && skipped.task_message_id.is_none());
            assert!(calls.try_recv().is_err());
        }
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(30), finalized)
            .await
            .unwrap();
        let record = settled(&state, &run).await;
        assert_eq!(record.status, ScheduleRunStatus::Success, "{record:?}");
        // The execution finalizer and schedule completion are visible before
        // the router releases the prior registration. Wait for both.
        tokio::time::timeout(Duration::from_secs(30), async {
            while state
                .session_activation_router
                .has_activation_owner_or_reservation(id)
                .await
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("completed schedule must retire its activation");
        let reopened = ScheduleStore::new(directory.path().to_path_buf())
            .await
            .unwrap();
        let super::super::store::ChatTarget::Shared(Some(binding)) = reopened
            .chat_target(&schedule.id, &schedule.run_config)
            .await
        else {
            panic!("shared chat must survive reopening the schedule index")
        };
        let saved = state.storage.load_session(id).await.unwrap().unwrap();
        let fallback = state
            .workspace_resolver
            .preview_session_fallback(id)
            .unwrap();
        let saved_path = std::path::PathBuf::from(saved.workspace_path_meta().unwrap());
        assert_eq!(
            bamboo_config::paths::path_to_display_string(&saved_path.canonicalize().unwrap()),
            bamboo_config::paths::path_to_display_string(&fallback.canonicalize().unwrap())
        );
        assert_eq!(&binding.session_id, id);
        assert_eq!(binding.run_id, run);
        records.push(record);
    }
    assert_eq!(records[0].session_id, records[1].session_id);
    assert_ne!(records[0].run_id, records[1].run_id);
    let id = records[0].session_id.as_ref().unwrap();
    let durable = state.storage.load_session(id).await.unwrap().unwrap();
    assert_eq!(durable.metadata["schedule_run_id"], records[1].run_id);
    assert_eq!(durable.last_run_status().as_deref(), Some("completed"));
    let task_ids: Vec<_> = durable
        .messages
        .iter()
        .filter(|m| m.role == Role::User && m.content.contains("Give a short confirmation"))
        .map(|m| m.id.as_str())
        .collect();
    assert_eq!(
        task_ids,
        records
            .iter()
            .map(|r| r.task_message_id.as_deref().unwrap())
            .collect::<Vec<_>>()
    );
    assert_ne!(task_ids[0], task_ids[1]);
    assert_eq!(
        durable
            .messages
            .iter()
            .filter(|m| m.content == "Scheduled response")
            .count(),
        2
    );
    state.shutdown().await;
}

#[tokio::test]
async fn cancelling_a_live_occurrence_preserves_other_runs_and_the_schedule() {
    let directory = tempfile::tempdir().unwrap();
    let (state, schedule, mut provider_entered) = held_schedule(&directory, true).await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;

    let mut runs = Vec::new();
    for _ in 0..3 {
        let request = test::TestRequest::post()
            .uri(&format!("/api/v1/schedules/{}/run", schedule.id))
            .to_request();
        let response = test::call_service(&app, request).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = test::read_body_json(response).await;
        let run_id = body["run_id"].as_str().unwrap().to_owned();
        let HeldCall {
            release,
            saw_prior_answer,
        } = tokio::time::timeout(Duration::from_secs(30), provider_entered.recv())
            .await
            .expect("scheduled execution must reach its synthetic provider")
            .unwrap();
        assert!(!saw_prior_answer);
        let record = state.schedule_store.get_run_record(&run_id).await.unwrap();
        assert_eq!(record.status, ScheduleRunStatus::Running);
        let session_id = record.session_id.unwrap();
        let finalized = state.agent_runners.read().await[&session_id].wait_for_exact_finalization();
        runs.push((run_id, session_id, release, finalized));
    }
    let [(cancelled, cancelled_session, held_cancelled, cancelled_finalized), (peer, peer_session, release_peer, peer_finalized), (racing, _, release_racing, racing_finalized)] =
        runs.try_into().ok().unwrap();
    assert!(
        !state
            .schedule_manager
            .request_ordinary_run_cancel(&schedule.id, &cancelled, &peer_session)
            .await
    );
    let mut cancelled_events = state
        .get_session_event_sender(&cancelled_session)
        .await
        .subscribe();
    let cancel_request = |run_id: &str| {
        test::TestRequest::post()
            .uri(&format!(
                "/api/v1/schedules/{}/runs/{run_id}/cancel",
                schedule.id
            ))
            .to_request()
    };
    let response = test::call_service(&app, cancel_request(&cancelled)).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let body: Value = test::read_body_json(response).await;
    assert_eq!(
        body,
        json!({"schedule_id": schedule.id, "run_id": cancelled, "status": "cancel_requested"})
    );
    let duplicate = test::call_service(&app, cancel_request(&cancelled)).await;
    let status = duplicate.status();
    let body: Value = test::read_body_json(duplicate).await;
    assert_eq!(body["run_id"], cancelled);
    match status {
        StatusCode::ACCEPTED => assert_eq!(body["status"], "cancel_requested"),
        StatusCode::OK => assert_eq!(body["status"], "cancelled"),
        other => panic!("repeat cancel must acknowledge the same execution: {other} {body}"),
    }
    assert!(!state.agent_runners.read().await[&peer_session]
        .cancel_token
        .is_cancelled());
    release_peer.send(()).unwrap();
    let (request, ()) = tokio::join!(test::call_service(&app, cancel_request(&racing)), async {
        let _ = release_racing.send(());
    });
    assert!(matches!(
        request.status(),
        StatusCode::ACCEPTED | StatusCode::OK
    ));
    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(cancelled_finalized, peer_finalized, racing_finalized);
    })
    .await
    .expect("each exact execution must finalize");
    drop(held_cancelled);

    let cancelled_record = state
        .schedule_store
        .get_run_record(&cancelled)
        .await
        .unwrap();
    assert_eq!(cancelled_record.status, ScheduleRunStatus::Cancelled);
    assert_eq!(
        cancelled_record.session_id.as_deref(),
        Some(cancelled_session.as_str())
    );
    let persisted = state
        .persistence
        .storage()
        .load_session(&cancelled_session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.last_run_status().as_deref(), Some("cancelled"));
    let mut terminal_events = Vec::new();
    let mut failed_notice = false;
    while let Ok(event) = cancelled_events.try_recv() {
        match event {
            AgentEvent::Cancelled { .. } => terminal_events.push("cancelled"),
            AgentEvent::Error { message }
                if message == bamboo_agent_core::agent::events::USER_CANCELLATION_MESSAGE =>
            {
                terminal_events.push("native cancellation");
            }
            AgentEvent::Error { .. } => terminal_events.push("error"),
            AgentEvent::Complete { .. } => terminal_events.push("complete"),
            AgentEvent::Notification { category, .. } => failed_notice |= category == "run_failed",
            _ => {}
        }
    }
    let text = persisted.messages.last().unwrap().content.as_str();
    assert_eq!(
        (text, terminal_events.as_slice(), failed_notice),
        (
            "Scheduled run cancelled.",
            ["native cancellation"].as_slice(),
            false
        ),
        "the stopped occurrence's persisted transcript and events agree with its schedule record"
    );
    let peer_record = state.schedule_store.get_run_record(&peer).await.unwrap();
    assert_eq!(peer_record.status, ScheduleRunStatus::Success);
    let raced = state.schedule_store.get_run_record(&racing).await.unwrap();
    assert!(matches!(
        raced.status,
        ScheduleRunStatus::Success | ScheduleRunStatus::Cancelled
    ));
    for record in [cancelled_record, raced] {
        let response = test::call_service(&app, cancel_request(&record.run_id)).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["status"], json!(record.status));
        assert_eq!(body["completed_at"], json!(record.completed_at));
    }
    let after = state
        .schedule_store
        .get_schedule(&schedule.id)
        .await
        .unwrap();
    assert!(after.enabled);
    assert_eq!(after.state.next_fire_at, schedule.state.next_fire_at);
    assert_eq!(after.state.running_run_count, 0);
    assert_eq!(after.state.total_run_count, 3);
    assert_eq!(
        after.state.total_success_count + after.state.total_failure_count,
        3
    );
    assert!(state
        .schedule_manager
        .ordinary_run_owners
        .lock()
        .unwrap()
        .is_empty());
    state.shutdown().await;
}

#[tokio::test]
async fn old_occurrence_cancellation_never_signals_a_replacement_generation() {
    let directory = tempfile::tempdir().unwrap();
    let schedule_store = Arc::new(
        ScheduleStore::new(directory.path().to_path_buf())
            .await
            .unwrap(),
    );
    let job = ScheduleRunJob {
        run_id: "occurrence".into(),
        schedule_id: "schedule".into(),
        schedule_name: "Schedule".into(),
        run_config: ScheduleRunConfig::default(),
        scheduled_for: Utc::now(),
        claimed_at: Utc::now(),
        was_catch_up: false,
    };
    for acknowledged in [false, true] {
        let (tx, _rx) = mpsc::channel(1);
        let runner = AgentRunner::new();
        let original_token = runner.cancel_token.clone();
        let owner_table = OrdinaryRunOwners::default();
        let owner =
            OrdinaryRunRegistration::new(&owner_table, &job, "same-session", &runner.run_id)
                .unwrap();
        let manager = ScheduleManager {
            tx: tx.downgrade(),
            shutdown: Default::default(),
            schedule_store: schedule_store.clone(),
            update_admission: Default::default(),
            scheduled_workflows: Default::default(),
            ordinary_run_owners: owner_table,
            agent_runners: Arc::new(RwLock::new(HashMap::from([(
                "same-session".into(),
                runner,
            )]))),
            native_execution: None,
            guard_progress: Default::default(),
        };
        if acknowledged {
            assert!(
                manager
                    .request_ordinary_run_cancel("schedule", "occurrence", "same-session")
                    .await
            );
            let runners = manager.agent_runners.read().await;
            assert!(matches!(
                runners["same-session"].status,
                AgentStatus::Pending
            ));
        }
        let successor = AgentRunner::new();
        let successor_token = successor.cancel_token.clone();
        manager
            .agent_runners
            .write()
            .await
            .insert("same-session".into(), successor);
        assert_eq!(
            manager
                .request_ordinary_run_cancel("schedule", "occurrence", "same-session")
                .await,
            acknowledged
        );
        assert_eq!(original_token.is_cancelled(), acknowledged);
        assert!(!successor_token.is_cancelled());
        drop(owner);
        assert!(manager.ordinary_run_owners.lock().unwrap().is_empty());
        assert!(
            !manager
                .request_ordinary_run_cancel("schedule", "occurrence", "same-session")
                .await
        );
    }
}
