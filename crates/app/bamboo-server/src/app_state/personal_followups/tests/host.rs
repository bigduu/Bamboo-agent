//! Boot the real Store, Host worker, REST routes and provider registry. The
//! provider records only whether the request crossed the tool-free boundary.
use super::*;
use crate::{app_state::AppState, routes::configure_routes};
use actix_web::{
    dev::Service,
    http::{Method, StatusCode},
    test as webtest, web, App, HttpMessage,
};
use bamboo_agent_core::tools::ToolSchema;
use bamboo_domain::Message;
use bamboo_engine::session_app::supervisor::SupervisorSessionService;
use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{
    sync::Notify,
    time::{timeout, Duration as Timeout},
};

const URI: &str = "/api/v1/personal/followups";
const MODEL: &str = "personal-inference";
const PROVIDER: &str = "personal-fixture";

#[derive(Default)]
struct Provider {
    calls: AtomicUsize,
    slow: bool,
    entered: Notify,
    cancelled: Arc<Notify>,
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
        assert_eq!(context["goal"], "Check milestone");
        assert_eq!(
            context["evidence"]["owner_updates_newest_first"][0],
            "Milestone reached"
        );
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.slow {
            let _inference = Inference(self.cancelled.clone());
            self.entered.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(Box::pin(futures::stream::iter([
            Ok(LLMChunk::Token(
                json!({"action":"complete","text":"Milestone confirmed","next_minutes":60})
                    .to_string(),
            )),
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
        let home = tempfile::tempdir().unwrap();
        let mut config = Config::from_data_dir(Some(home.path().into()));
        config.provider = PROVIDER.into();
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
        SupervisorSessionService::new(state.storage.clone())
            .get_or_create_default(MODEL)
            .await
            .unwrap();
        Self {
            _home: home,
            state: web::Data::new(state),
            provider,
        }
    }

    async fn control(&self, mut action: Value) -> Value {
        let service = &self.state.personal_followups;
        action["expected_revision"] = service.read(false).await.unwrap()["revision"].clone();
        service
            .edit(serde_json::from_value(action).unwrap())
            .await
            .unwrap()
    }

    async fn check(&self) -> Uuid {
        let data = self
            .control(json!({"action":"start","source":{"kind":"inbox"},"goal":"Check milestone"}))
            .await;
        let id = serde_json::from_value::<Uuid>(data["watches"][0]["id"].clone()).unwrap();
        assert_eq!(self.provider.calls.load(Ordering::SeqCst), 0);
        self.control(
            json!({"action":"signal","id":id,"event_id":"first","text":"Milestone reached"}),
        )
        .await;
        id
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.state.mcp_proxy_shutdown.cancel();
    }
}

#[actix_web::test]
async fn owner_routes_are_private_and_nonowners_cannot_create_any_work() {
    let host = Host::boot(false).await;
    let app = webtest::init_service(
        App::new()
            .app_data(host.state.clone())
            .configure(configure_routes),
    )
    .await;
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
    let request = |path: &str, method: Method, ip: &str| {
        webtest::TestRequest::default()
            .method(method)
            .uri(&format!("{URI}{path}"))
            .peer_addr(ip.parse().unwrap())
    };
    let local = "127.0.0.1:1234";
    let response = webtest::call_service(&app, request("", Method::GET, local).to_request()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("cache-control").unwrap(),
        "private, no-store"
    );
    let snapshot: Value = webtest::read_body_json(response).await;
    let pause = json!({"action":"pause_all","expected_revision":snapshot["revision"]});
    for (path, method) in [
        ("", Method::GET),
        ("/status", Method::GET),
        ("/actions", Method::POST),
    ] {
        let remote = request(path, method.clone(), "192.0.2.1:1234").set_json(&pause);
        let run = request(path, method, local).set_json(&pause);
        assert_eq!(
            webtest::call_service(&app, remote.to_request())
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            webtest::call_service(&worker, run.to_request())
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    let summary: Value =
        webtest::call_and_read_body_json(&app, request("/status", Method::GET, local).to_request())
            .await;
    assert_eq!(
        summary,
        json!({"active":0,"paused":false,"unread":0,"proposed":0})
    );
    for expected in [StatusCode::OK, StatusCode::CONFLICT] {
        let edit = request("/actions", Method::POST, local).set_json(&pause);
        assert_eq!(
            webtest::call_service(&app, edit.to_request())
                .await
                .status(),
            expected
        );
    }
    assert_eq!(host.provider.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn genuine_host_wakes_for_authorized_update_without_starting_chat_or_tools() {
    let host = Host::boot(false).await;
    let id = host.check().await;
    let snapshot = timeout(Timeout::from_secs(25), async {
        loop {
            let data = host.state.personal_followups.read(false).await.unwrap();
            if data["watches"][0]["last_check_at"].is_string() {
                return data;
            }
            tokio::time::sleep(Timeout::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(snapshot["watches"][0]["status"], "completed", "{snapshot}");
    assert_eq!(snapshot["reports"][0]["watch_id"], json!(id));
    assert_eq!(snapshot["reports"][0]["text"], "Milestone confirmed");
    assert_eq!(host.provider.calls.load(Ordering::SeqCst), 1);
    let session = host
        .state
        .storage
        .load_session(DEFAULT_SUPERVISOR_SESSION_ID)
        .await
        .unwrap()
        .unwrap();
    assert!(session.messages.is_empty());
    assert!(!session.has_pending_question());
    assert!(
        !std::fs::read_to_string(host._home.path().join("personal-followups.json"))
            .unwrap()
            .contains("Milestone reached")
    );
}

#[tokio::test]
async fn pause_and_shutdown_drop_inflight_model_before_any_publication() {
    for action in ["pause", "stop", "drop"] {
        let host = Host::boot(true).await;
        host.check().await;
        timeout(Timeout::from_secs(25), host.provider.entered.notified())
            .await
            .unwrap();
        match action {
            "stop" => {
                host.state.proactive_shutdown.cancel();
                assert!(host.state.personal_followups.read(false).await.is_err());
                assert!(!host.state.mcp_proxy_shutdown.is_cancelled());
            }
            "drop" => host.state.mcp_proxy_shutdown.cancel(),
            _ => {
                host.control(json!({"action":"pause_all"})).await;
            }
        }
        timeout(Timeout::from_secs(10), host.provider.cancelled.notified())
            .await
            .unwrap();
        let guard = host.state.personal_followups.store.access().await;
        assert!(guard.as_ref().unwrap().book.reports.is_empty());
        assert_eq!(host.provider.calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn superseding_an_inflight_signal_keeps_the_attempt_cooldown() {
    let host = Host::boot(true).await;
    let id = host.check().await;
    timeout(Timeout::from_secs(25), host.provider.entered.notified())
        .await
        .unwrap();
    host.control(json!({
        "action":"signal", "id":id, "event_id":"second", "text":"Additional progress"
    }))
    .await;
    timeout(Timeout::from_secs(10), host.provider.cancelled.notified())
        .await
        .unwrap();
    timeout(Timeout::from_secs(15), async {
        loop {
            let guard = host.state.personal_followups.store.access().await;
            let book = &guard.as_ref().unwrap().book;
            let watch = &book.watches[0];
            if watch.reason == Some(Reason::Budget) {
                assert_eq!(
                    watch.next_check_at,
                    watch.last_attempt_at.map(|at| at + Duration::minutes(1))
                );
                assert!(watch.last_check_at.is_none());
                assert_eq!(book.attempts.len(), 1);
                break;
            }
            drop(guard);
            tokio::time::sleep(Timeout::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(host.provider.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn disabled_source_blocks_new_requests_but_owner_can_pause_and_remove() {
    let host = Host::boot(false).await;
    let data = host
        .control(json!({"action":"start","goal":"Check milestone","source":{"kind":"inbox"}}))
        .await;
    let id = &data["watches"][0]["id"];
    let service = &host.state.personal_followups;
    let mut session = host
        .state
        .storage
        .load_root_authority(DEFAULT_SUPERVISOR_SESSION_ID)
        .await
        .unwrap()
        .unwrap();
    for name in [
        "personal_ledger",
        "ledger",
        "default::personal_followup",
        "default::personal_ledger",
    ] {
        session
            .metadata
            .insert("disabled_tools".into(), json!([name]).to_string());
        assert!(
            service
                .allowed(&session, Some(&Source::Agenda))
                .await
                .is_err(),
            "{name}"
        );
    }
    host.state.config.write().await.tools.disabled = vec!["personal_followup".into()];
    let edit = serde_json::from_value(json!({"action":"signal","id":id,"event_id":"event","text":"news","expected_revision":data["revision"]})).unwrap();
    assert!(matches!(service.edit(edit).await, Err(Error::Forbidden)));
    host.control(json!({"action":"pause","id":id})).await;
    let data = host.control(json!({"action":"remove","id":id})).await;
    assert!(data["watches"].as_array().unwrap().is_empty());
}
