use bamboo_agent_core::tools::ToolClass;
use tokio::sync::{mpsc, Notify};

use super::*;

const REQUEST: &str = "Coordinate the boundary review before assigning work.";
const SHARED_HISTORY: &str = "An earlier shared backlog item.";
const STALE_POST: &str = "@Peer Please review using the original selection.";
const REVIEW_POST: &str = "Please review the boundary cases.";
const REVIEW_ROLE: &str = "Review boundary cases";

struct Coordinator {
    group: Uuid,
    operation_id: Uuid,
    lookups: mpsc::UnboundedSender<Value>,
    resume: Arc<Notify>,
}

fn select_reviewer(members: &Value) -> &Value {
    let mut candidates = members
        .as_array()
        .unwrap()
        .iter()
        .filter(|member| member["role"] == REVIEW_ROLE);
    let reviewer = candidates
        .next()
        .expect("a silent Reviewer is in the roster");
    assert!(candidates.next().is_none());
    assert_eq!(reviewer["name"], "Peer");
    &reviewer["id"]
}

#[async_trait]
impl LLMProvider for Coordinator {
    async fn chat_stream(
        &self,
        messages: &[ChatMessage],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> std::result::Result<LLMStream, LLMError> {
        let result = |id: &str| {
            messages
                .iter()
                .find(|message| message.tool_call_id.as_deref() == Some(id))
        };
        let chunk = if !messages
            .iter()
            .any(|message| message.content.contains(REQUEST))
        {
            LLMChunk::Token("Ready.".into())
        } else if let Some(tool) = tools.iter().find(|tool| tool.function.name == "discussion") {
            let actions = tool.function.parameters["properties"]["action"]["enum"]
                .as_array()
                .unwrap();
            assert!(actions.contains(&json!("list_members")));
            assert!(tool
                .function
                .description
                .contains("check the roster before choosing"));
            let lookup = |id| {
                discussion_call(
                    tool,
                    id,
                    json!({"action":"list_members","group_id":self.group}),
                )
            };
            if let Some(posted) = result("review-post") {
                let receipt: Value = serde_json::from_str(&posted.content).unwrap();
                assert_eq!(
                    receipt["posted"]["post"]["operation_id"],
                    json!(self.operation_id)
                );
                LLMChunk::Token("Review routed.".into())
            } else if let Some(fresh) = result("roster-refresh") {
                let payload: Value = serde_json::from_str(&fresh.content).unwrap();
                let member = select_reviewer(&payload["members"]).clone();
                self.lookups.send(payload).unwrap();
                discussion_call(
                    tool,
                    "review-post",
                    json!({
                        "action":"post","group_id":self.group,"operation_id":self.operation_id,
                        "text":REVIEW_POST,"mention":member,
                    }),
                )
            } else if let Some(rejected) = result("stale-review-post") {
                assert!(
                    rejected
                        .content
                        .contains("Select a recipient in this discussion"),
                    "{}",
                    rejected.content
                );
                lookup("roster-refresh")
            } else if let Some(first) = result("roster-first") {
                assert!(messages
                    .iter()
                    .any(|message| message.content.contains(REQUEST)
                        && message
                            .content
                            .contains("use discussion.list_members before choosing recipients")));
                let payload: Value = serde_json::from_str(&first.content).unwrap();
                let member = select_reviewer(&payload["members"]).clone();
                self.lookups.send(payload).unwrap();
                self.resume.notified().await;
                discussion_call(
                    tool,
                    "stale-review-post",
                    json!({
                        "action":"post","group_id":self.group,"operation_id":Uuid::new_v4(),
                        "text":STALE_POST,"mention":member,
                    }),
                )
            } else {
                lookup("roster-first")
            }
        } else {
            let tool = tools
                .iter()
                .find(|tool| tool.function.name == "discover_capabilities")
                .expect("the discussion tool is discoverable");
            discussion_call(
                tool,
                "discover-roster",
                json!({"query":"discussion","kinds":["tool"],"limit":1}),
            )
        };
        Ok(Box::pin(futures::stream::iter([
            Ok(chunk),
            Ok(LLMChunk::Done),
        ])))
    }
}

#[test]
fn coordinator_reads_the_silent_reviewer_and_uses_current_member_identity() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| actix_web::rt::System::new().block_on(exercise_roster()))
        .unwrap()
        .join()
        .unwrap();
}

async fn context_for(host: &Host, id: &str) -> ToolCtx {
    let session = host.state.discussions.root(id).await.unwrap();
    let mut context = ToolCtx::none("discussion-roster-fixture");
    context.session_id = Some(Arc::from(id));
    context.executing_caller = Some(Arc::new(SessionCallerReference::from(&session)));
    context
}

async fn exercise_roster() {
    let group = Uuid::new_v4();
    let other_group = Uuid::new_v4();
    let operation_id = Uuid::new_v4();
    let (lookups, mut observed) = mpsc::unbounded_channel();
    let resume = Arc::new(Notify::new());
    let host = Host::start_with_provider(
        &[
            ("owner", "PRIVATE OWNER HISTORY"),
            ("coordinator", "PRIVATE COORDINATOR HISTORY"),
            ("previous-reviewer", "PRIVATE PREVIOUS REVIEWER HISTORY"),
            ("current-reviewer", "PRIVATE CURRENT REVIEWER HISTORY"),
            ("outsider", "PRIVATE OTHER ROOM HISTORY"),
        ],
        None,
        Arc::new(Coordinator {
            group,
            operation_id,
            lookups,
            resume: resume.clone(),
        }),
    )
    .await;
    let client = Client::new();
    let room = host.owner_url(&format!("/{group}"));
    let members = format!("{room}/members");
    let posts = format!("{room}/messages");
    let owner = response_json(client.post(host.owner_url("")).json(&json!({
        "operation_id":group,"title":"Boundary review",
        "settings":{"session_id":"owner","name":"Peer","role":"Implement boundary cases"},
    })))
    .await["member"]["id"]
        .clone();
    let coordinator = response_json(client.post(&members).json(&json!({
        "session_id":"coordinator","name":"Coordinator","role":"Coordinate review","wake_on_mention":true,
    }))).await["local_members"][1]["member_id"].clone();
    let previous = response_json(client.post(&members).json(&json!({
        "session_id":"previous-reviewer","name":"Peer","role":REVIEW_ROLE,"wake_on_mention":true,
    })))
    .await["local_members"][2]["member_id"]
        .clone();
    response_json(client.post(host.owner_url("")).json(&json!({
        "operation_id":other_group,"title":"Other room",
        "settings":{"session_id":"outsider","name":"Peer","role":"Another assignment"},
    })))
    .await;
    response_json(client.post(&posts).json(&json!({
        "operation_id":Uuid::new_v4(),"text":SHARED_HISTORY,
    })))
    .await;
    response_json(client.post(&posts).json(&json!({
        "operation_id":Uuid::new_v4(),"text":REQUEST,"mention":coordinator,
    })))
    .await;
    host.state.discussions.poll().await.unwrap();

    let first = tokio::time::timeout(Duration::from_secs(20), observed.recv())
        .await
        .expect("coordinator did not read the room")
        .unwrap();
    assert_eq!(
        first,
        json!({
            "group_id":group,"you":coordinator,"members":[
                {"id":owner,"name":"Peer","role":"Implement boundary cases"},
                {"id":coordinator,"name":"Coordinator","role":"Coordinate review","kind":"agent"},
                {"id":previous,"name":"Peer","role":REVIEW_ROLE,"kind":"agent"},
            ],
        })
    );
    host.state.discussions.poll().await.unwrap();
    let page = response_json(client.get(&room)).await;
    assert_eq!(page["last_sequence"], 2);
    let silent = host
        .state
        .session_inbox
        .inspect("previous-reviewer")
        .await
        .unwrap();
    assert_eq!(silent.pending + silent.claimed, 0);
    assert!(host
        .state
        .session_inbox
        .inspect_wake_readiness("previous-reviewer", Utc::now())
        .await
        .unwrap()
        .ready
        .is_none());

    let tool = DiscussionTool(host.state.discussions.clone());
    assert_eq!(
        tool.classify(&json!({"action":"list_members","group_id":group})),
        ToolClass::READONLY_PARALLEL,
    );
    for (session, room_id) in [("outsider", group), ("coordinator", other_group)] {
        assert!(tool
            .invoke(
                json!({"action":"list_members","group_id":room_id}),
                context_for(&host, session).await
            )
            .await
            .is_err());
    }
    response_json(
        client
            .patch(format!("{members}/{}", owner.as_str().unwrap()))
            .json(&json!({
                "role":"Implement fixed boundaries",
            })),
    )
    .await;
    response_json(client.delete(format!("{members}/{}", previous.as_str().unwrap()))).await;
    let current = response_json(client.post(&members).json(&json!({
        "session_id":"current-reviewer","name":"Peer","role":REVIEW_ROLE,
    })))
    .await["local_members"][2]["member_id"]
        .clone();
    assert_ne!(current, previous);
    resume.notify_one();
    let fresh = tokio::time::timeout(Duration::from_secs(20), observed.recv())
        .await
        .expect("coordinator did not refresh the rejected target")
        .unwrap();
    assert_eq!(fresh["you"], coordinator);
    assert_eq!(fresh["members"][0]["role"], "Implement fixed boundaries");
    assert_eq!(select_reviewer(&fresh["members"]), &current);
    assert!(!fresh["members"]
        .as_array()
        .unwrap()
        .iter()
        .any(|member| member["id"] == previous));

    let published = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let page = response_json(client.get(&room)).await;
            if page["last_sequence"].as_u64().unwrap() >= 3 {
                assert_eq!(page["last_sequence"], 3);
                break page["messages"][2].clone();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("coordinator did not post after the fresh roster");
    assert_eq!(published["author"]["id"], coordinator);
    assert_eq!(published["post"]["mention"], current);
    assert_eq!(published["post"]["text"], REVIEW_POST);
    assert!(published["mention_members"]
        .as_array()
        .is_none_or(Vec::is_empty));
    host.state.discussions.poll().await.unwrap();
    let deliveries = host
        .state
        .session_inbox
        .claim("current-reviewer", 8)
        .await
        .unwrap();
    assert_eq!(deliveries.len(), 1);
    assert!(deliveries[0]
        .envelope
        .to_provider_message()
        .unwrap()
        .content
        .contains(REVIEW_POST));
    host.state
        .session_inbox
        .ack("current-reviewer", &deliveries[0])
        .await
        .unwrap();
    for session in ["owner", "previous-reviewer"] {
        let inbox = host.state.session_inbox.inspect(session).await.unwrap();
        assert_eq!(inbox.pending + inbox.claimed, 0, "{session}");
    }
    response_json(client.delete(format!("{members}/{}", current.as_str().unwrap()))).await;
    let replay = tool
        .invoke(
            json!({
                "action":"post","group_id":group,"operation_id":operation_id,
                "text":REVIEW_POST,"mention":current,
            }),
            context_for(&host, "coordinator").await,
        )
        .await
        .unwrap()
        .into_tool_result();
    assert!(replay.success);
    assert_eq!(
        serde_json::from_str::<Value>(&replay.result).unwrap()["posted"],
        published
    );
    host.state.discussions.poll().await.unwrap();
    assert_eq!(response_json(client.get(&room)).await["last_sequence"], 3);
    let inbox = host
        .state
        .session_inbox
        .inspect("current-reviewer")
        .await
        .unwrap();
    assert_eq!(inbox.pending + inbox.claimed, 0);
    host.server.stop(false).await;
}
