use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use actix_web::{dev::ServerHandle, web, App, HttpServer};
use async_trait::async_trait;
use bamboo_agent_core::tools::{Tool, ToolCtx, ToolSchema};
use bamboo_domain::{
    FunctionCall, Message as ChatMessage, ProviderModelRef, SessionPermissionMode, ToolCall,
};
use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream, ProviderRegistry};
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};

use super::*;
use crate::AppState;

struct Reviewer {
    group: Uuid,
}

#[async_trait]
impl LLMProvider for Reviewer {
    async fn chat_stream(
        &self,
        messages: &[ChatMessage],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> std::result::Result<LLMStream, LLMError> {
        let mention = messages
            .iter()
            .find(|message| message.content.contains("Please review the pagination"));
        let tool = tools.iter().find(|tool| tool.function.name == "discussion");
        let chunk = if let (Some(mention), Some(tool)) = (mention, tool) {
            assert!(mention.content.contains("Review boundary cases"));
            assert!(messages
                .iter()
                .any(|m| m.content == "PRIVATE REVIEWER CONTEXT"));
            assert!(!messages
                .iter()
                .any(|m| m.content.contains("PRIVATE IMPLEMENTER CONTEXT")));
            let call = |id: &str, args: Value| {
                LLMChunk::ToolCalls(vec![ToolCall {
                    id: id.into(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: tool.function.name.clone(),
                        arguments: args.to_string(),
                    },
                }])
            };
            if messages
                .iter()
                .any(|message| message.tool_call_id.as_deref() == Some("discussion-post"))
            {
                LLMChunk::Token("Review published.".into())
            } else if let Some(read) = messages
                .iter()
                .find(|message| message.tool_call_id.as_deref() == Some("discussion-read"))
            {
                let history: Value =
                    serde_json::from_str(&read.content).expect("Agent read discussion history");
                assert_eq!(history["you"]["role"], "Review boundary cases");
                assert_eq!(
                    history["discussion"]["messages"][0]["post"]["text"],
                    "Pagination is ready for review."
                );
                let implementer = history["discussion"]["members"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|member| member["name"] == "Implementer")
                    .unwrap();
                call(
                    "discussion-post",
                    json!({"action":"post", "group_id":self.group,
                    "operation_id":Uuid::new_v4(), "text":"Try the same cursor twice.", "mention":implementer["id"]}),
                )
            } else {
                call(
                    "discussion-read",
                    json!({"action":"read", "group_id":self.group, "after":0}),
                )
            }
        } else {
            LLMChunk::Token("Ready.".into())
        };
        Ok(Box::pin(futures::stream::iter([
            Ok(chunk),
            Ok(LLMChunk::Done),
        ])))
    }
}

struct Host {
    _home: tempfile::TempDir,
    origin: String,
    state: web::Data<AppState>,
    server: ServerHandle,
}

impl Host {
    async fn start(group: Uuid, sessions: &[(&str, &str)]) -> Self {
        const PROVIDER: &str = "openai";
        const MODEL: &str = "discussion-fixture";
        let home = tempfile::tempdir().unwrap();
        let workspace = home.path().canonicalize().unwrap();
        let mut config = bamboo_llm::Config::from_data_dir(Some(workspace.clone()));
        config.provider = PROVIDER.into();
        let provider: Arc<dyn LLMProvider> = Arc::new(Reviewer { group });
        let state = web::Data::new(
            Box::pin(AppState::new_with_provider(
                home.path().into(),
                config,
                provider.clone(),
            ))
            .await
            .unwrap(),
        );
        state.provider_registry.replace_with(ProviderRegistry::new(
            std::collections::HashMap::from([(PROVIDER.into(), provider)]),
            PROVIDER.into(),
        ));
        for (session_id, private) in sessions {
            let mut session = Session::new(*session_id, MODEL);
            session.model_ref = Some(ProviderModelRef::new(PROVIDER, MODEL));
            session.set_provider_name(PROVIDER);
            session.workspace = Some(workspace.to_string_lossy().into());
            session.set_workspace_path_meta(workspace.to_string_lossy());
            session.title_generated = true;
            session.add_message(ChatMessage::user(*private));
            session.add_message(ChatMessage::assistant("Ready.", None));
            session
                .agent_runtime_state
                .get_or_insert_with(Default::default)
                .set_permission_mode(SessionPermissionMode::Bypass);
            state.storage.save_session(&session).await.unwrap();
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let app = state.clone();
        let server = HttpServer::new(move || {
            App::new()
                .app_data(app.clone())
                .configure(crate::routes::configure_routes)
        })
        .workers(1)
        .disable_signals()
        .listen(listener)
        .unwrap()
        .run();
        let handle = server.handle();
        actix_web::rt::spawn(server);
        Self {
            _home: home,
            origin,
            state,
            server: handle,
        }
    }

    fn owner_url(&self, suffix: &str) -> String {
        format!("{}/api/v1/discussions{suffix}", self.origin)
    }
}

async fn response_json(request: reqwest::RequestBuilder) -> Value {
    let response = request.send().await.unwrap();
    let status = response.status();
    let body = response.json::<Value>().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

#[test]
fn local_agents_have_independent_context_and_can_mention_either_session() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| actix_web::rt::System::new().block_on(exercise_discussion()))
        .unwrap()
        .join()
        .unwrap();
}

async fn exercise_discussion() {
    let group = Uuid::new_v4();
    let host = Host::start(
        group,
        &[
            ("implementer", "PRIVATE IMPLEMENTER CONTEXT"),
            ("reviewer", "PRIVATE REVIEWER CONTEXT"),
        ],
    )
    .await;
    let client = Client::new();
    let create = json!({
        "operation_id": group, "title": "Pagination review",
        "settings": {"session_id":"implementer", "name":"Implementer", "role":"Implement pagination"},
    });
    let created = response_json(client.post(host.owner_url("")).json(&create)).await;
    assert_eq!(
        response_json(client.post(host.owner_url("")).json(&create)).await,
        created
    );

    let app = actix_web::test::init_service(
        App::new()
            .app_data(host.state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let remote_request = actix_web::test::TestRequest::get()
        .uri(&format!("/api/v1/discussions/{group}"))
        .peer_addr("203.0.113.9:1234".parse().unwrap())
        .insert_header(("host", "localhost"))
        .insert_header(("x-forwarded-for", "127.0.0.1"))
        .to_request();
    assert_eq!(
        actix_web::test::call_service(&app, remote_request)
            .await
            .status(),
        actix_web::http::StatusCode::UNAUTHORIZED,
    );

    let url = host.owner_url(&format!("/{group}/members"));
    let settings = json!({
        "session_id":"reviewer", "name":"Reviewer", "role":"Review draft", "wake_on_mention":true,
    });
    let added = response_json(client.post(&url).json(&settings)).await;
    assert_eq!(
        response_json(client.post(&url).json(&settings)).await,
        added
    );
    let rooms = response_json(client.get(host.owner_url(""))).await;
    assert_eq!(rooms, json!([added]));
    let links = added["local_members"].as_array().unwrap();
    assert_eq!(links.len(), 2);
    assert_eq!(links[0]["session_id"], "implementer");
    assert_eq!(links[0]["member_id"], created["member"]["id"]);
    assert_eq!(links[1]["session_id"], "reviewer");
    assert!(links[1]["session_birth"].is_string());
    let reviewer_id = links[1]["member_id"].clone();
    let member_id = reviewer_id.as_str().unwrap();
    let changed = response_json(
        client
            .patch(host.owner_url(&format!("/{group}/members/{member_id}")))
            .json(&json!({"role":"Review boundary cases"})),
    )
    .await;
    assert_eq!(changed["local_members"], added["local_members"]);

    // The tool uses the original executing Session, not a group ID as a grant.
    let stranger = Session::new("stranger", "discussion-fixture");
    host.state.storage.save_session(&stranger).await.unwrap();
    let stranger = host.state.discussions.root("stranger").await.unwrap();
    let mut context = ToolCtx::none("foreign-group-probe");
    context.session_id = Some(Arc::from(stranger.id.as_str()));
    context.executing_caller = Some(Arc::new(SessionCallerReference::from(&stranger)));
    assert!(DiscussionTool(host.state.discussions.clone())
        .invoke(json!({"action":"read", "group_id":group}), context)
        .await
        .is_err());

    let post_url = host.owner_url(&format!("/{group}/messages"));
    response_json(client.post(&post_url).json(&json!({
        "operation_id": Uuid::new_v4(), "text": "Pagination is ready for review.", "mention": null,
    })))
    .await;
    let room = response_json(client.get(host.owner_url(&format!("/{group}?after=0")))).await;
    assert_eq!(room["messages"].as_array().unwrap().len(), 1);
    assert_eq!(room["members"].as_array().unwrap().len(), 2);
    assert!(!room.to_string().contains("PRIVATE"));
    assert!(!room.to_string().contains("session_id"));
    let reviewer_root = host.state.discussions.root("reviewer").await.unwrap();
    let binding = host
        .state
        .discussions
        .binding_for_session(group, &reviewer_root)
        .await
        .unwrap();
    host.state.discussions.poll_binding(binding).await.unwrap();
    assert!(host
        .state
        .session_inbox
        .claim("reviewer", 8)
        .await
        .unwrap()
        .is_empty());

    let mention = json!({"operation_id": Uuid::new_v4(), "text": "Please review the pagination.", "mention": reviewer_id});
    let first = response_json(client.post(&post_url).json(&mention)).await;
    assert_eq!(
        response_json(client.post(&post_url).json(&mention)).await,
        first
    );

    let reply = tokio::time::timeout(Duration::from_secs(18), async {
        loop {
            let page =
                response_json(client.get(host.owner_url(&format!("/{group}?after=0")))).await;
            let messages = page["messages"].as_array().unwrap();
            if messages.len() >= 3 {
                assert_eq!(messages.len(), 3);
                assert_eq!(messages[2]["kind"], "agent");
                assert_eq!(messages[2]["author"]["id"], reviewer_id);
                assert_eq!(messages[2]["post"]["text"], "Try the same cursor twice.");
                assert_eq!(messages[2]["post"]["mention"], created["member"]["id"]);
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    if reply.is_err() {
        let history = host
            .state
            .storage
            .load_session("reviewer")
            .await
            .unwrap()
            .unwrap();
        let backlog = host.state.session_inbox.inspect("reviewer").await.unwrap();
        panic!("a mention must wake the reviewer and let its tool post a reply: {backlog:?}; messages: {:?}",
            history.messages.iter().map(|message| (&message.role, &message.content)).collect::<Vec<_>>());
    }
    let binding = host.state.discussions.binding(group).await.unwrap();
    host.state
        .discussions
        .poll_binding(binding.clone())
        .await
        .unwrap();
    host.state.discussions.poll_binding(binding).await.unwrap();
    let queue = host
        .state
        .session_inbox
        .claim("implementer", 8)
        .await
        .unwrap();
    assert_eq!(
        queue.len(),
        1,
        "poll replay delivers one targeted Inbox entry"
    );
    assert!(queue[0]
        .envelope
        .to_provider_message()
        .unwrap()
        .content
        .contains("Try the same cursor twice."));
    assert!(host
        .state
        .session_inbox
        .inspect_wake_readiness("implementer", Utc::now())
        .await
        .unwrap()
        .ready
        .is_none());
    host.state
        .session_inbox
        .ack("implementer", &queue[0])
        .await
        .unwrap();
    let implementer_id = created["member"]["id"].as_str().unwrap();
    response_json(
        client
            .patch(host.owner_url(&format!("/{group}/members/{implementer_id}")))
            .json(&json!({"role":"Verify pagination fixes"})),
    )
    .await;
    // Replay a page whose Inbox receipt was persisted before its cursor.
    let mut replay = host.state.discussions.binding(group).await.unwrap();
    replay.delivery_cursor = 0;
    host.state.discussions.poll_binding(replay).await.unwrap();
    assert!(host
        .state
        .session_inbox
        .claim("implementer", 8)
        .await
        .unwrap()
        .is_empty());
    response_json(client.post(&post_url).json(&json!({
        "operation_id": Uuid::new_v4(), "text": "Please check the cursor.",
        "mention": created["member"]["id"],
    })))
    .await;
    let binding = host.state.discussions.binding(group).await.unwrap();
    host.state.discussions.poll_binding(binding).await.unwrap();
    let entries = host
        .state
        .session_inbox
        .claim("implementer", 8)
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    let content = entries[0].envelope.to_provider_message().unwrap().content;
    assert!(content.contains("Please check the cursor."));
    assert!(content.contains("Verify pagination fixes"));

    let member_id = reviewer_id.as_str().unwrap();
    let member_url = host.owner_url(&format!("/{group}/members/{member_id}"));
    let stale_binding = host
        .state
        .discussions
        .binding_for_session(group, &reviewer_root)
        .await
        .unwrap();
    let removed = response_json(client.delete(&member_url)).await;
    assert_eq!(removed["local_members"].as_array().unwrap().len(), 1);
    assert_eq!(response_json(client.delete(&member_url)).await, removed);
    assert!(host
        .state
        .discussions
        .binding_for_session(group, &reviewer_root)
        .await
        .is_err());
    assert!(host
        .state
        .discussions
        .view(&stale_binding, None)
        .await
        .is_err());
    let page = response_json(client.get(host.owner_url(&format!("/{group}?after=0")))).await;
    assert_eq!(page["members"].as_array().unwrap().len(), 1);
    assert_eq!(page["messages"][1]["mention_name"], "Reviewer");
    assert_eq!(page["messages"][2]["author"]["id"], reviewer_id);
    let private_history = host
        .state
        .storage
        .load_session("reviewer")
        .await
        .unwrap()
        .unwrap();
    assert!(private_history
        .messages
        .iter()
        .any(|message| message.content == "PRIVATE REVIEWER CONTEXT"));
    host.server.stop(false).await;
}
