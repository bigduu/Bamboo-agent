//! Real Chat Completions transport through the storage-backed execution path.
use super::*;
use bamboo_llm::providers::openai::OpenAIProvider;
use bamboo_tools::tools::exec_command::ExecCommandScope;
use std::time::Duration;

const PRIVATE: &str = "discarded-private-fragment";
const LOST: &str = "gateway: connection lost mid-reply (unexpected EOF)";

fn sse(frames: &[serde_json::Value]) -> ResponseTemplate {
    let body = frames
        .iter()
        .map(|frame| format!("data: {frame}\n\n"))
        .collect::<String>();
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_string(body)
}

fn delta(fields: serde_json::Value) -> serde_json::Value {
    serde_json::json!({"choices":[{"index":0,"delta":fields}]})
}

fn lost() -> serde_json::Value {
    serde_json::json!({"error":{"message":LOST}})
}

fn client(server: &MockServer) -> Arc<OpenAIProvider> {
    Arc::new(
        OpenAIProvider::new("synthetic-key")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap()),
    )
}

struct OneDrop(AtomicUsize);
impl Respond for OneDrop {
    fn respond(&self, _: &wiremock::Request) -> ResponseTemplate {
        use serde_json::json;
        match self.0.fetch_add(1, Ordering::SeqCst) {
            0 => sse(&[
                json!({"choices":[{"index":0, "finish_reason":"tool_calls","delta":{
                    "tool_calls":[{"id":"completed-before-drop","type":"function","index":0,"function":{"name":"Read","arguments":"{}"}}]
                }}]}),
            ]),
            1 => sse(&[delta(json!({"reasoning_content":PRIVATE})), lost()]),
            _ => sse(&[
                json!({"choices":[{"index":0,"delta":{"content":"recovered"},"finish_reason":"stop"}]}),
            ]),
        }
    }
}

#[tokio::test]
async fn resumes_only_inference_and_preserves_completed_tool_once() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(OneDrop(AtomicUsize::new(0)))
        .mount(&server)
        .await;
    let tools = Arc::new(CountingTool(AtomicUsize::new(0)));
    let (_temp, agent, storage) =
        build_direct_execute_agent(client(&server), None, Some(tools.clone())).await;
    let mut session = Session::new("headless-resume", "test-model");
    session.add_message(Message::user("one original input"));
    storage.save_session(&session).await.unwrap();
    let (tx, mut rx) = mpsc::channel(256);
    let scope = Arc::new(ExecCommandScope::headless(&session.id));
    tokio::time::timeout(
        Duration::from_secs(10),
        scope.scope(agent.execute(&mut session, direct_request(tx, CancellationToken::new()))),
    )
    .await
    .unwrap()
    .unwrap();
    let requests = generation_requests(&server).await;
    assert_eq!(requests.len(), 3);
    assert_eq!(tools.0.load(Ordering::SeqCst), 1);
    for request in &requests[1..] {
        let body = String::from_utf8_lossy(&request.body);
        assert_eq!(body.matches("mid-loop tool result").count(), 1);
        assert!(!body.contains(PRIVATE));
    }
    while let Ok(event) = rx.try_recv() {
        assert!(!matches!(
            event,
            AgentEvent::ReasoningToken { .. }
                | AgentEvent::VisibleMessageDiscard { .. }
                | AgentEvent::Error { .. }
        ));
    }
    let saved = storage.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.content == "one original input")
            .count(),
        1
    );
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.tool_call_id.as_deref() == Some("completed-before-drop"))
            .count(),
        1
    );
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.content == "recovered")
            .count(),
        1
    );
    assert!(!serde_json::to_string(&saved.messages)
        .unwrap()
        .contains(PRIVATE));
}

#[tokio::test]
async fn rejects_visible_text_tool_fragments_other_owners_and_spent_retries() {
    use serde_json::json;
    for (case, expected) in [
        ("text", 1),
        ("tool", 1),
        ("other", 1),
        ("unrelated", 1),
        ("deadline", 1),
        ("twice", 2),
    ] {
        let server = MockServer::start().await;
        let mut frames = vec![delta(json!({"reasoning_content":PRIVATE}))];
        match case {
            "text" => frames.push(delta(json!({"content":"visible partial"}))),
            "tool" => frames.push(delta(json!({"tool_calls":[{"index":0,"id":"partial","function":{"name":"Read","arguments":"{"}}]}))),
            _ => {}
        }
        frames.push(if case == "unrelated" {
            json!({"error":{"message":format!("invalid_request_error: input contains {LOST}")}})
        } else {
            lost()
        });
        Mock::given(method("POST"))
            .respond_with(sse(&frames))
            .mount(&server)
            .await;
        let tools = Arc::new(CountingTool(AtomicUsize::new(0)));
        let (_temp, agent, storage) =
            build_direct_execute_agent(client(&server), None, Some(tools.clone())).await;
        let mut session = Session::new(case, "test-model");
        session.add_message(Message::user("only one input"));
        storage.save_session(&session).await.unwrap();
        let (tx, _rx) = mpsc::channel(256);
        let owner = if case == "other" {
            "another-session"
        } else {
            &session.id
        };
        let scope = Arc::new(ExecCommandScope::headless(owner));
        let deadline = (case == "deadline")
            .then(|| crate::runtime::config::RunDeadline::new(Duration::from_millis(100)));
        let result = scope
            .scope(agent.execute_with_inputs_and_upstream_retry(
                &mut session,
                direct_request(tx, CancellationToken::new()),
                None,
                bamboo_llm::retry::UpstreamRetry::Bounded,
                deadline,
            ))
            .await;
        assert!(result.is_err(), "{case}");
        assert_eq!(generation_requests(&server).await.len(), expected, "{case}");
        assert_eq!(tools.0.load(Ordering::SeqCst), 0);
        let saved = storage.load_session(&session.id).await.unwrap().unwrap();
        if case != "deadline" {
            let interrupted = saved
                .messages
                .iter()
                .filter(|m| {
                    m.metadata
                        .as_ref()
                        .is_some_and(|v| v["interrupted"] == true)
                })
                .collect::<Vec<_>>();
            assert_eq!(interrupted.len(), 1, "{case}");
            assert!(interrupted[0].tool_calls.is_none());
        }
    }
}
