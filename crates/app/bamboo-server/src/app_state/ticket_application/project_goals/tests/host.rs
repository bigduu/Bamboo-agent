use super::*;
mod monitoring;
use crate::app_state::ticket_application::project_manager::{
    ManagerRequest, SupervisorProjectRequest,
};
use crate::{app_state::AppState, routes::configure_routes};
use actix_web::{
    dev::Service,
    http::{Method, StatusCode},
    test as webtest, web, App, HttpMessage,
};
use bamboo_agent_core::tools::ToolSchema;
use bamboo_domain::Message;
use bamboo_domain::{SessionCallerReference, DEFAULT_SUPERVISOR_SESSION_ID};
use bamboo_engine::session_app::supervisor::SupervisorSessionService;
use bamboo_llm::{Config, LLMChunk, LLMError, LLMProvider, LLMStream, ProviderRegistry};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{
    sync::Notify,
    time::{timeout, Duration as Timeout},
};

const REPORTS: &str = "/api/v1/personal/project-reports";
const MODEL: &str = "project-inference";
const PROVIDER: &str = "project-fixture";

#[derive(Default)]
struct Provider {
    calls: AtomicUsize,
    slow: bool,
    entered: Notify,
    cancelled: Arc<Notify>,
    release: Notify,
}

struct Inference(Arc<Notify>);
impl Drop for Inference {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[async_trait::async_trait]
impl LLMProvider for Provider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        tokens: Option<u32>,
        model: &str,
    ) -> Result<LLMStream, LLMError> {
        assert_eq!(model, MODEL);
        assert!(tools.is_empty());
        assert_eq!(tokens, Some(1024));
        assert_eq!(messages.len(), 2);
        let context: Value = serde_json::from_str(&messages[1].content).unwrap();
        assert!(context["objective"].is_string());
        assert_eq!(context["mode"], "observe");
        assert_eq!(context["evidence"]["ticket_count"], 0);
        assert!(context.get("manager").is_none());
        assert!(context.get("project_path").is_none());
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.slow && context["objective"] == "Slow" {
            let _inference = Inference(self.cancelled.clone());
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(Box::pin(futures::stream::iter([
            Ok(LLMChunk::Token(decision("progress").to_string())),
            Ok(LLMChunk::Done),
        ])))
    }
}

struct Host {
    _home: tempfile::TempDir,
    state: web::Data<AppState>,
    provider: Arc<Provider>,
}

impl Host {
    async fn boot(slow: bool) -> Self {
        let host = Self::new_host(slow).await;
        SupervisorSessionService::new(host.state.storage.clone())
            .get_or_create_default(MODEL)
            .await
            .unwrap();
        host
    }

    async fn new_host(slow: bool) -> Self {
        Self::reopen(tempfile::tempdir().unwrap(), slow).await
    }

    async fn reopen(home: tempfile::TempDir, slow: bool) -> Self {
        let mut config = Config::from_data_dir(Some(home.path().into()));
        config.provider = PROVIDER.into();
        config.features.ticket_mutation = false;
        config.features.provider_model_ref = true;
        config.defaults = Some(
            serde_json::from_value(json!({
                "chat":{"provider":PROVIDER,"model":MODEL}
            }))
            .unwrap(),
        );
        config
            .memory_mut()
            .get_or_insert_with(Default::default)
            .auto_dream_enabled = false;
        let provider = Arc::new(Provider {
            slow,
            ..Default::default()
        });
        let state = Box::pin(AppState::new_with_provider(
            home.path().into(),
            config,
            provider.clone(),
        ))
        .await
        .unwrap();
        state.provider_registry.replace_with(ProviderRegistry::new(
            std::collections::HashMap::from([(
                PROVIDER.into(),
                provider.clone() as Arc<dyn LLMProvider>,
            )]),
            PROVIDER.into(),
        ));
        Self {
            _home: home,
            state: web::Data::new(state),
            provider,
        }
    }

    async fn edit(&self, project: &ProjectId, mut value: Value) -> Value {
        let app = &self.state.tickets;
        value["expected_revision"] = app.project_goal(project).await.unwrap()["revision"].clone();
        app.edit_project_goal(project, serde_json::from_value(value).unwrap())
            .await
            .unwrap()
    }

    async fn wait_progress(&self, project: &ProjectId) -> Value {
        timeout(Timeout::from_secs(12), async {
            loop {
                let data = self.state.tickets.project_goal(project).await.unwrap();
                if data["reports"][0]["kind"] == "progress" {
                    return data;
                }
                assert_eq!(data["goal"]["status"], "active", "{data}");
                assert_ne!(data["goal"]["reason"], "model", "{data}");
                tokio::time::sleep(Timeout::from_millis(30)).await;
            }
        })
        .await
        .expect("Project update published")
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.state.mcp_proxy_shutdown.cancel();
    }
}

fn start(text: &str) -> Value {
    json!({"action":"start","objective":text,"acceptance":"Owner confirms delivery","language":"en"})
}

#[actix_web::test]
async fn first_goal_binds_the_personal_bot_before_its_first_open_without_enabling_work() {
    let host = Host::new_host(false).await;
    let state = &host.state;
    assert!(state
        .storage
        .load_root_authority(DEFAULT_SUPERVISOR_SESSION_ID)
        .await
        .unwrap()
        .is_none());
    let id = state.project_store.create("First", None).unwrap().id;
    let started = host.edit(&id, start("Track delivery")).await;
    assert_eq!(started["dispatch_enabled"], false);
    let current = host.wait_progress(&id).await;
    let opened = SupervisorSessionService::new(state.storage.clone())
        .get_or_create_default(MODEL)
        .await
        .unwrap();
    assert!(!opened.created);
    assert!(state.tickets.service.get().is_none());
    let goal = &current["goal"]["id"];
    host.edit(&id, json!({"action":"pause","id":goal})).await;
    let resumed = host.edit(&id, json!({"action":"resume","id":goal})).await;
    assert_eq!(resumed["goal"]["status"], "active");
    assert_eq!(host.provider.calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn callers_can_propose_but_only_the_owner_can_enable_a_goal_and_read_across_projects() {
    let host = Host::boot(false).await;
    let state = &host.state;
    let app = &state.tickets;
    let first = state.project_store.create("First", None).unwrap().id;
    let second = state.project_store.create("Second", None).unwrap().id;
    let owner = state
        .storage
        .expect_root_authority(DEFAULT_SUPERVISOR_SESSION_ID)
        .await;
    let caller = SessionCallerReference::from(&owner);
    let listing = app
        .supervisor_project_manager(
            &caller,
            SupervisorProjectRequest::Projects {
                query: Some("first".into()),
                offset: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(listing["projects"], json!([{"id":first,"name":"First"}]));
    assert!(app.service.get().is_none());
    let proposal = json!({"action":"propose_goal","project_id":first,"operation_id":Uuid::new_v4(),"objective":"Release","acceptance":"Artifacts"});
    let propose = || {
        app.supervisor_project_manager(
            &caller,
            serde_json::from_value::<SupervisorProjectRequest>(proposal.clone()).unwrap(),
        )
    };
    let receipt = propose().await.unwrap();
    assert_eq!(receipt["authorized"], false);
    assert_eq!(propose().await.unwrap()["replayed"], true);
    let view = app.project_goal(&first).await.unwrap();
    assert_eq!(view["goal"]["status"], "proposed");
    assert!(view["goal"]["next_check_at"].is_null());
    assert_eq!(host.provider.calls.load(Ordering::SeqCst), 0);
    assert!(serde_json::from_value::<ManagerRequest>(
        json!({"action":"approve","id":receipt["proposal_id"]})
    )
    .is_err());
    assert!(
        serde_json::from_value::<ManagerRequest>(json!({"action":"goal","project_id":second}))
            .is_err()
    );
    let approval = json!({"action":"approve","id":receipt["proposal_id"],"mode":"observe","language":"en","expected_revision":view["revision"]});
    app.edit_project_goal(&first, serde_json::from_value(approval.clone()).unwrap())
        .await
        .unwrap();
    assert!(matches!(
        app.edit_project_goal(&first, serde_json::from_value(approval).unwrap())
            .await,
        Err(Error::Conflict)
    ));
    let current = host.wait_progress(&first).await;
    assert_eq!(current["goal"]["next_reason"], "Review the next test run");
    assert_eq!(current["goal"]["evidence"]["ticket_count"], 0);
    assert_eq!(current["reports"][0]["origin"], "manager");
    assert_eq!(current["reports"][0]["evidence"]["accepted_count"], 0);
    let binding = state
        .project_store
        .get(&first)
        .unwrap()
        .project_manager
        .unwrap();
    let manager = state
        .storage
        .expect_root_authority(&binding.session_id.to_string())
        .await;
    let pm = SessionCallerReference::from(&manager);
    let scoped = app
        .project_manager_work(&pm, ManagerRequest::Goal {})
        .await
        .unwrap();
    assert_eq!(scoped["goal"]["objective"], "Release");
    assert_eq!(scoped["reports"][0]["project_id"], json!(first));
    assert!(app.reports_for_supervisor(&pm).await.is_err());
    let inbox = app
        .supervisor_project_manager(&caller, SupervisorProjectRequest::ProjectReports {})
        .await
        .unwrap();
    assert_eq!(inbox["unread"], 1);
    assert_eq!(
        app.project_reports(true, None).await.unwrap(),
        json!({"unread":1})
    );
    assert!(app.project_goal(&second).await.unwrap()["reports"]
        .as_array()
        .unwrap()
        .is_empty());
    let other = app.project_goal(&second).await.unwrap();
    let ack = json!({"action":"ack","expected_revision":other["revision"],"ids":[current["reports"][0]["id"]]});
    assert!(matches!(
        app.edit_project_goal(&second, serde_json::from_value(ack).unwrap())
            .await,
        Err(Error::Invalid)
    ));
    let all = app.project_reports(false, None).await.unwrap();
    let ack = json!({"action":"ack","expected_revision":all["revision"],"ids":[current["reports"][0]["id"]]});
    let read = app
        .project_reports(false, Some(serde_json::from_value(ack).unwrap()))
        .await
        .unwrap();
    assert_eq!(read["reports"][0]["read"], true);
    assert_eq!(
        app.project_reports(true, None).await.unwrap(),
        json!({"unread":0})
    );
    assert_eq!(host.provider.calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn project_pause_cancels_its_own_provider_without_blocking_other_projects() {
    let host = Host::boot(true).await;
    let first = host.state.project_store.create("Slow", None).unwrap().id;
    let second = host.state.project_store.create("Other", None).unwrap().id;
    host.edit(&first, start("Slow")).await;
    timeout(Timeout::from_secs(10), host.provider.entered.notified())
        .await
        .unwrap();
    host.edit(&second, start("Other")).await;
    let other = host.wait_progress(&second).await;
    let paused = host.edit(&first, json!({"action":"pause_activity"})).await;
    assert_eq!(paused["activity"]["paused"], true);
    assert!(paused["goal"]["next_check_at"].is_null());
    timeout(Timeout::from_secs(5), host.provider.cancelled.notified())
        .await
        .unwrap();
    let individually = host
        .edit(&second, json!({"action":"pause","id":other["goal"]["id"]}))
        .await;
    assert_eq!(individually["goal"]["status"], "paused");
    host.edit(&second, json!({"action":"pause_activity"})).await;
    let resumed = host
        .edit(&second, json!({"action":"resume_activity"}))
        .await;
    assert_eq!(resumed["goal"]["status"], "paused");
    assert_eq!(resumed["activity"]["paused"], false);
    assert_eq!(host.provider.calls.load(Ordering::SeqCst), 2);
}

#[actix_web::test]
async fn queued_publication_does_not_deadlock_the_scheduler_behind_it() {
    let host = Host::boot(true).await;
    let id = host.state.project_store.create("Slow", None).unwrap().id;
    host.edit(&id, start("Slow")).await;
    timeout(Timeout::from_secs(10), host.provider.entered.notified())
        .await
        .unwrap();
    let service = &host.state.tickets.project_goals;
    let owner = service.access().await.unwrap();
    host.provider.release.notify_one();
    timeout(Timeout::from_secs(3), host.provider.cancelled.notified())
        .await
        .unwrap();
    // Queue publication on the held lock, then ask the scheduler to
    // acquire the same lock. An inline job poller would strand both.
    tokio::time::sleep(Timeout::from_millis(250)).await;
    service.wake.notify_one();
    tokio::time::sleep(Timeout::from_millis(150)).await;
    drop(owner);
    let current = host.wait_progress(&id).await;
    assert_eq!(current["goal"]["status"], "active");
}

#[actix_web::test]
async fn resuming_a_missing_manager_refuses_without_creating_a_replacement() {
    let host = Host::boot(false).await;
    let state = &host.state;
    let id = state
        .project_store
        .create("Retired manager", None)
        .unwrap()
        .id;
    host.edit(&id, start("Follow the rollout")).await;
    let running = host.wait_progress(&id).await;
    let original = state.project_store.get(&id).unwrap();
    let manager = original
        .project_manager
        .as_ref()
        .unwrap()
        .session_id
        .to_string();
    assert!(state.storage.delete_session(&manager).await.unwrap());
    let service = &state.tickets.project_goals;
    {
        let mut guard = service.access().await.unwrap();
        let entry = guard.as_mut().unwrap().book.projects.get_mut(&id).unwrap();
        entry.goal.next_check_at = Some(Utc::now());
    }
    service.wake.notify_one();
    let blocked = timeout(Timeout::from_secs(12), async {
        loop {
            let view = state.tickets.project_goal(&id).await.unwrap();
            if view["goal"]["status"] == "blocked" {
                break view;
            }
            tokio::time::sleep(Timeout::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(blocked["goal"]["reason"], "permission");
    assert_eq!(blocked["reports"][0]["kind"], "blocked");
    let resume = json!({"action":"resume","id":running["goal"]["id"],"expected_revision":blocked["revision"]});
    assert!(matches!(
        state
            .tickets
            .edit_project_goal(&id, serde_json::from_value(resume).unwrap())
            .await,
        Err(Error::Forbidden)
    ));
    let after = state.project_store.get(&id).unwrap();
    assert_eq!(after.revision, original.revision);
    assert_eq!(after.project_manager, original.project_manager);
    assert_eq!(host.provider.calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn manager_pending_input_reaches_the_owner_without_a_model_call() {
    let host = Host::boot(false).await;
    let state = &host.state;
    let id = state.project_store.create("Needs input", None).unwrap().id;
    let mut manager = project_manager::ensure_manager(
        &state.project_store,
        &state.persistence,
        &state.config,
        &state.account_sink,
        &id,
    )
    .await
    .unwrap();
    manager.set_last_run_status("awaiting_response");
    state.storage.save_session(&manager).await.unwrap();
    host.edit(&id, start("Ask before release")).await;
    let view = timeout(Timeout::from_secs(10), async {
        loop {
            let current = state.tickets.project_goal(&id).await.unwrap();
            if current["goal"]["status"] == "blocked" {
                break current;
            }
            tokio::time::sleep(Timeout::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert!(view["goal"]["reason"].is_null());
    assert!(view["goal"]["blocker"]
        .as_str()
        .unwrap()
        .contains("pending question"));
    assert_eq!(view["reports"][0]["kind"], "blocked");
    assert_eq!(view["reports"][0]["origin"], "host");
    assert_eq!(host.provider.calls.load(Ordering::SeqCst), 0);
}

#[actix_web::test]
async fn event_only_wait_reports_new_manager_input_without_another_inference() {
    let host = Host::boot(false).await;
    let state = &host.state;
    let id = state.project_store.create("Decision", None).unwrap().id;
    host.edit(&id, start("Wait for a decision")).await;
    host.wait_progress(&id).await;
    let service = &state.tickets.project_goals;
    let entry = {
        let mut guard = service.access().await.unwrap();
        let entry = guard.as_mut().unwrap().book.projects.get_mut(&id).unwrap();
        entry.goal.hold(Status::Active, Some(Reason::Changes));
        entry.clone()
    };
    let identity = entry.identity.clone().unwrap();
    let mut manager = state.storage.expect_session(&identity.manager).await;
    let job = Arc::new(check::Job {
        id: id.clone(),
        timed: false,
        fence: DispatchFence {
            identity,
            stop: entry.lease.clone().unwrap(),
            expires: entry.goal.expires_at.unwrap(),
        },
        entry,
    });
    job.clone().run(state.tickets.clone()).await.unwrap();
    assert_eq!(
        state.tickets.project_goal(&id).await.unwrap()["goal"]["reason"],
        "changes"
    );
    manager.set_last_run_status("awaiting_response");
    state.storage.save_session(&manager).await.unwrap();
    job.run(state.tickets.clone()).await.unwrap();
    let view = state.tickets.project_goal(&id).await.unwrap();
    assert_eq!(view["goal"]["status"], "blocked");
    assert_eq!(view["reports"][0]["kind"], "blocked");
    assert_eq!(host.provider.calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn start_transaction_denies_a_busy_or_revoked_dispatch_setting() {
    use bamboo_tickets::Error as TicketError;
    let host = Host::boot(false).await;
    let state = &host.state;
    let (project, book, _live) = fixture();
    let entry = &book.projects[&project.id];
    let fence = DispatchFence {
        identity: entry.identity.clone().unwrap(),
        stop: entry.lease.clone().unwrap(),
        expires: entry.goal.expires_at.unwrap(),
    };
    let mut config = state.config.write().await;
    config.features.ticket_mutation = true;
    config.features.ticket_dispatch = true;
    assert!(matches!(
        fence.validate_commit(&state.tickets),
        Err(TicketError::RevisionConflict)
    ));
    drop(config);
    fence.validate_commit(&state.tickets).unwrap();
    state.config.write().await.features.ticket_dispatch = false;
    assert!(matches!(
        fence.validate_commit(&state.tickets),
        Err(TicketError::ScopeDenied(_))
    ));
    state.config.write().await.features.ticket_dispatch = true;
    fence.stop.cancel();
    assert!(matches!(
        fence.validate_commit(&state.tickets),
        Err(TicketError::RevisionConflict)
    ));
}

#[actix_web::test]
async fn irreversible_exit_cancels_pending_project_inference() {
    let host = Host::boot(true).await;
    let id = host.state.project_store.create("Slow", None).unwrap().id;
    host.edit(&id, start("Slow")).await;
    timeout(Timeout::from_secs(10), host.provider.entered.notified())
        .await
        .unwrap();
    host.state.proactive_shutdown.cancel();
    timeout(Timeout::from_secs(5), host.provider.cancelled.notified())
        .await
        .unwrap();
    assert_eq!(
        host.state
            .tickets
            .project_reports(true, None)
            .await
            .unwrap(),
        json!({"unread":0})
    );
}

#[actix_web::test]
async fn owner_routes_are_uncached_and_deny_work_credentials() {
    let host = Host::boot(false).await;
    let id = host.state.project_store.create("Scope", None).unwrap().id;
    let uri = format!("/api/v1/projects/{id}/goals");
    let app = crate::test_http::app(host.state.clone(), configure_routes).await;
    let worker = webtest::init_service(
        App::new()
            .app_data(host.state.clone())
            .wrap_fn(|req, svc| {
                req.extensions_mut()
                    .insert(crate::codex_run_tokens::CodexRunAuthContext {
                        session_id: "worker".into(),
                    });
                svc.call(req)
            })
            .configure(configure_routes),
    )
    .await;
    for (path, method, body) in [
        (uri.clone(), Method::GET, json!({})),
        (
            format!("{uri}/actions"),
            Method::POST,
            json!({"action":"pause_activity","expected_revision":"old"}),
        ),
        (
            format!("{uri}/actions"),
            Method::POST,
            json!({"action":"allow_monitoring_resume","id":Uuid::new_v4(),"expires_at":Utc::now(),"expected_revision":"old"}),
        ),
        (REPORTS.into(), Method::GET, json!({})),
        (format!("{REPORTS}/status"), Method::GET, json!({})),
        (
            format!("{REPORTS}/actions"),
            Method::POST,
            json!({"action":"ack","expected_revision":"old","ids":[]}),
        ),
    ] {
        let request = |ip: &str| {
            webtest::TestRequest::default()
                .method(method.clone())
                .uri(&path)
                .peer_addr(ip.parse().unwrap())
                .set_json(&body)
                .to_request()
        };
        let local = "127.0.0.1:1234";
        assert_eq!(
            webtest::call_service(&worker, request(local))
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            webtest::call_service(&app, request("192.0.2.1:1234"))
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
        let response = webtest::call_service(&app, request(local)).await;
        assert_eq!(
            response.headers().get("cache-control").unwrap(),
            "private, no-store"
        );
        assert_eq!(
            response.status(),
            if method == Method::GET {
                StatusCode::OK
            } else {
                StatusCode::CONFLICT
            }
        );
    }
}
