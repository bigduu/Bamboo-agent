//! Exercise owner mentions across actual provider and terminal event boundaries.
use super::*;
use bamboo_agent_core::AgentEvent;
use tokio::sync::{broadcast, mpsc, oneshot};

const TARGET: &str = "reviewer";
const TEXT: &str = "Check boundary number 3800";
const WAIT: Duration = Duration::from_secs(50);

struct Call {
    messages: Vec<ChatMessage>,
    reply: oneshot::Sender<LLMChunk>,
}

struct Held(mpsc::UnboundedSender<Call>);

#[async_trait]
impl LLMProvider for Held {
    async fn chat_stream(
        &self,
        messages: &[ChatMessage],
        _: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> std::result::Result<LLMStream, LLMError> {
        let (reply, receive) = oneshot::channel();
        self.0
            .send(Call {
                messages: messages.to_vec(),
                reply,
            })
            .unwrap();
        let chunk = receive.await.expect("test must release provider");
        Ok(Box::pin(futures::stream::iter([
            Ok(chunk),
            Ok(LLMChunk::Done),
        ])))
    }
}

fn count_complete(events: &mut broadcast::Receiver<AgentEvent>) -> usize {
    let mut count = 0;
    loop {
        match events.try_recv() {
            Ok(AgentEvent::Complete { .. }) => count += 1,
            Ok(AgentEvent::Error { message }) => panic!("Host failed: {message}"),
            Ok(_) => (),
            Err(broadcast::error::TryRecvError::Empty) => return count,
            Err(error) => panic!("lost events: {error}"),
        }
    }
}

async fn exercise(active: bool, wake: bool, tool: bool) {
    let (send, mut calls) = mpsc::unbounded_channel();
    let host = Host::start_with_provider(
        &[
            ("author", "Private owner notes"),
            (TARGET, "Private reviewer notes"),
        ],
        None,
        Arc::new(Held(send)),
    )
    .await;
    let state = &host.state;
    let mut events = state.get_session_event_sender(TARGET).await.subscribe();
    let client = Client::new();
    let group = Uuid::new_v4();
    response_json(client.post(host.owner_url("")).json(&json!({
        "operation_id":group, "title":"Review",
        "settings":{"session_id":"author","name":"Lead","role":"Assign tasks"}
    })))
    .await;
    let added = response_json(client.post(host.owner_url(&format!("/{group}/members"))).json(&json!({
        "session_id":TARGET,"name":"Reviewer","role":"Review edge cases","wake_on_mention":wake
    }))).await;
    let member = &added["local_members"][1]["member_id"];
    let initial = if active {
        std::fs::write(host._home.path().join("note.txt"), "original source").unwrap();
        let chat = client
            .post(format!("{}/api/v1/chat", host.origin))
            .json(&json!({
                "session_id":TARGET,"model":"discussion-fixture","message":"Check the change"
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let started: Value = chat.json().await.unwrap();
        assert_eq!(started["status"], "started", "{started}");
        let call = tokio::time::timeout(WAIT, calls.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(!call.messages.iter().any(|m| m.content.contains(TEXT)));
        let run = state
            .session_activation_router
            .current_run_id(TARGET)
            .await
            .unwrap();
        Some((call, run))
    } else {
        None
    };
    let url = host.owner_url(&format!("/{group}/messages"));
    let post = json!({"operation_id":Uuid::new_v4(),"text":TEXT,"mentions":[member]});
    let first = response_json(client.post(&url).json(&post)).await;
    assert_eq!(first, response_json(client.post(&url).json(&post)).await);
    state.discussions.poll().await.unwrap();
    state.discussions.poll().await.unwrap();
    let backlog = state.session_inbox.inspect(TARGET).await.unwrap();
    if active || !wake {
        assert_eq!(backlog.pending, 1);
        assert_eq!(backlog.activation_pending(), wake);
    }
    let mut original_run = None;
    if let Some((call, run)) = initial {
        assert!(calls.is_empty());
        assert_eq!(count_complete(&mut events), 0);
        original_run = Some(run);
        call.reply
            .send(if tool {
                LLMChunk::ToolCalls(vec![ToolCall {
                    id: "mention-read".into(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "Read".into(),
                        arguments: json!({"file_path":host._home.path().join("note.txt").canonicalize().unwrap()}).to_string(),
                    },
                }])
            } else {
                LLMChunk::Token("Initial answer.".into())
            })
            .unwrap();
    }
    if wake || tool {
        let next = tokio::time::timeout(WAIT, calls.recv())
            .await
            .expect("directed mention must reach provider")
            .unwrap();
        let current = state
            .session_activation_router
            .current_run_id(TARGET)
            .await
            .unwrap();
        if let Some(run) = original_run {
            assert_eq!(current, run, "mention must reach the same run");
        }
        assert_eq!(count_complete(&mut events), 0);
        let mentions = next
            .messages
            .iter()
            .filter(|m| m.content.contains(TEXT))
            .collect::<Vec<_>>();
        assert_eq!(mentions.len(), 1);
        let mention = &mentions[0].content;
        for expected in [
            r#""recipient_role":"Review edge cases""#,
            r#""author_kind":"human""#,
            "Lead",
        ] {
            assert!(mention.contains(expected), "{mention}");
        }
        if tool {
            assert_eq!(
                next.messages
                    .iter()
                    .filter(|m| m.tool_call_id.as_deref() == Some("mention-read")
                        && m.content.contains("original source"))
                    .count(),
                1
            );
        } else if active {
            assert!(next.messages.iter().any(|m| m.content == "Initial answer."));
        }
        next.reply
            .send(LLMChunk::Token("Reviewed.".into()))
            .unwrap();
    }
    if active || wake {
        tokio::time::timeout(WAIT, async {
            while state
                .session_activation_router
                .current_run_id(TARGET)
                .await
                .is_some()
            {
                assert!(calls.is_empty(), "unexpected additional request");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("run must finish");
        assert_eq!(count_complete(&mut events), 1);
    } else {
        assert!(state
            .session_activation_router
            .current_run_id(TARGET)
            .await
            .is_none());
        assert_eq!(count_complete(&mut events), 0);
    }
    assert!(calls.is_empty());
    let after = state.session_inbox.inspect(TARGET).await.unwrap();
    assert_eq!(after.pending, usize::from(!wake && !tool));
    let saved = state.storage.load_session(TARGET).await.unwrap().unwrap();
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.content.contains(TEXT))
            .count(),
        usize::from(wake || tool)
    );
    host.server.stop(false).await;
    host.state.shutdown().await;
}

#[actix_web::test]
async fn directed_mention_precedes_terminal_completion() {
    exercise(true, true, false).await;
}

#[actix_web::test]
async fn directed_mention_reaches_natural_tool_round_even_when_muted() {
    for wake in [true, false] {
        exercise(true, wake, true).await;
    }
}

#[actix_web::test]
async fn muted_mention_does_not_extend_a_terminal_answer() {
    exercise(true, false, false).await;
}

#[actix_web::test]
async fn only_wake_enabled_mentions_activate_idle_members() {
    for wake in [false, true] {
        exercise(false, wake, false).await;
    }
}
