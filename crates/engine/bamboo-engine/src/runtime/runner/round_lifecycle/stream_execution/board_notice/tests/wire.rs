use super::*;
use crate::runtime::runner::round_lifecycle::execute_llm_round;
use crate::session_app::child_session::{
    ChildRunnerInfo, ChildSessionEntry, ChildSessionError, ChildSessionPort, DeleteChildResult,
};
use crate::session_cache::SessionCacheMap;
use bamboo_domain::ToolCall;
use bamboo_llm::{LLMProvider, OpenAIProvider};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use tokio_util::sync::CancellationToken;
use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};

// Only the storage boundary is substituted. Use the real observer, fitting,
// request serializer, local HTTP provider response and acceptance path.
struct Observer {
    cache: Arc<SessionCacheMap>,
    revision: Arc<AtomicU64>,
}

#[async_trait::async_trait]
impl ChildSessionPort for Observer {
    async fn latest_peer_finding(
        &self,
        worker: &Session,
        since: chrono::DateTime<chrono::Utc>,
    ) -> Option<BoardFinding> {
        assert_eq!(since, worker.messages[0].created_at);
        self.cache
            .get(&worker.id)?
            .unseen_finding(worker, self.revision.load(Ordering::Relaxed))
    }
    async fn load_root_session(&self, _: &str) -> Result<Session, ChildSessionError> {
        unreachable!()
    }
    async fn load_child_for_parent(&self, _: &str, _: &str) -> Result<Session, ChildSessionError> {
        unreachable!()
    }
    async fn save_child_session(&self, _: &mut Session) -> Result<(), ChildSessionError> {
        unreachable!()
    }
    async fn save_child_session_authoritative_flags(
        &self,
        _: &mut Session,
    ) -> Result<(), ChildSessionError> {
        unreachable!()
    }
    async fn is_child_running(&self, _: &str) -> bool {
        unreachable!()
    }
    async fn list_children(&self, _: &str) -> Vec<ChildSessionEntry> {
        unreachable!()
    }
    async fn enqueue_child_run(&self, _: &Session, _: &Session) -> Result<(), ChildSessionError> {
        unreachable!()
    }
    async fn cancel_child_run_and_wait(&self, _: &str) -> Result<(), ChildSessionError> {
        unreachable!()
    }
    async fn delete_child_session(
        &self,
        _: &str,
        _: &str,
    ) -> Result<DeleteChildResult, ChildSessionError> {
        unreachable!()
    }
    async fn get_child_runner_info(&self, _: &str) -> Option<ChildRunnerInfo> {
        unreachable!()
    }
    async fn register_parent_wait_for_child(
        &self,
        _: &str,
        _: &str,
        _: Option<&str>,
    ) -> Result<(), ChildSessionError> {
        unreachable!()
    }
    async fn register_parent_wait_for_children(
        &self,
        _: &str,
        _: &[String],
        _: bamboo_domain::ChildWaitPolicy,
    ) -> Result<usize, ChildSessionError> {
        unreachable!()
    }
    async fn active_child_ids(&self, _: &str) -> Vec<String> {
        unreachable!()
    }
    async fn find_resident_child(&self, _: &str, _: &str) -> Option<String> {
        unreachable!()
    }
    async fn ensure_child_indexed(&self, _: &str) {
        unreachable!()
    }
}

#[tokio::test]
async fn board_notice_wire_acknowledges_once_and_suppresses_explicit_reads() {
    let server = MockServer::start().await;
    let chat = json!({
        "id":"mock","object":"chat.completion.chunk","created":0,"model":"model",
        "choices":[{"index":0,"delta":{"content":"Done"},"finish_reason":"stop"}]
    });
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {chat}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        ))
        .expect(4)
        .mount(&server)
        .await;
    let provider: Arc<dyn LLMProvider> = Arc::new(
        OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap()),
    );
    let mut child = worker();
    let cache = Arc::new(SessionCacheMap::new());
    cache.publish(child.clone());
    let revision = Arc::new(AtomicU64::new(7));
    let port: Arc<dyn ChildSessionPort> = Arc::new(Observer {
        cache: cache.clone(),
        revision: revision.clone(),
    });
    let config = AgentLoopConfig {
        model_name: Some("model".into()),
        team_observer: Some(Arc::downgrade(&port)),
        ..Default::default()
    };
    let tools = [board_schema()];
    let mode = CapabilityLoadingMode::StickyFallback;
    assert!(
        pending(&child, &config, child.messages.last(), &tools, &[], mode)
            .await
            .is_none()
    );
    // Drop a speculative request. Its revision is still available.
    drop(
        pending(&child, &config, child.messages.last(), &tools, &tools, mode)
            .await
            .unwrap(),
    );
    let (events, _receiver) = tokio::sync::mpsc::channel(128);
    for round in 0..4 {
        if round == 2 {
            revision.store(8, Ordering::Relaxed);
            child.add_message(Message::assistant(
                "",
                Some(vec![ToolCall::function(
                    "lookup",
                    TOOL,
                    r#"{"action":"search"}"#,
                )]),
            ));
            let mut message = Message::tool_result(
                "lookup",
                json!({
                    "notes":[{"kind":"finding","revision":8,"text":"evidence"}]
                })
                .to_string(),
            );
            message.metadata = Some(json!({"tool_name":TOOL}));
            child.add_message(message);
            assert!(
                pending(&child, &config, child.messages.last(), &tools, &tools, mode)
                    .await
                    .is_none()
            );
        }
        if round == 3 {
            revision.store(9, Ordering::Relaxed);
        }
        execute_llm_round(
            &mut child,
            &config,
            &provider,
            &events,
            &CancellationToken::new(),
            "worker",
            "model",
            &tools,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            cache.get("worker").unwrap().acknowledged_finding(&child),
            Some(if round == 3 { 9 } else { 7 })
        );
        assert!(!serde_json::to_string(&child)
            .unwrap()
            .contains("Peer finding r"));
    }
    let requests = server.received_requests().await.unwrap();
    let text: Vec<String> = requests
        .iter()
        .map(|r| r.body_json::<Value>().unwrap()["messages"].to_string())
        .collect();
    assert_eq!(text[0].matches(&hint(7)).count(), 1);
    assert!(!text[1].contains("Peer finding r"));
    assert!(!text[2].contains("Peer finding r"));
    assert_eq!(text[3].matches(&hint(9)).count(), 1);
}
