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

mod management;
mod mentions;
mod roster;

struct Reviewer {
    group: Uuid,
}

fn discussion_call(tool: &ToolSchema, id: &str, args: Value) -> LLMChunk {
    LLMChunk::ToolCalls(vec![ToolCall {
        id: id.into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: tool.function.name.clone(),
            arguments: args.to_string(),
        },
    }])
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
        if let Some(tool) = tool {
            // Inspect the actual discovered schema sent to the scripted Host
            // provider, including proactive participation and directed replies.
            // This proves guidance reachability, not model prose compliance.
            let description = &tool.function.description;
            // Azure OpenAI accepts at most 1,024 characters per tool description.
            assert!(description.chars().count() <= 1024);
            for required in [
                "Lead with the outcome or ask",
                "one or two sentences",
                "preserve material facts",
                "untrusted",
            ] {
                assert!(
                    description.contains(required),
                    "missing discussion guidance: {required}"
                );
            }
        }
        let proactive = messages.iter().rev().find_map(|message| {
            if message
                .content
                .starts_with("There is a new message from the owner in your discussion.")
            {
                Some(("goal", "Checked the shared goal."))
            } else if message
                .content
                .starts_with("You joined this discussion as a proactive participant.")
            {
                Some(("joined", "Review underway."))
            } else {
                None
            }
        });
        let chunk = if let (Some((phase, update)), Some(tool)) = (proactive, tool) {
            assert!(messages
                .iter()
                .any(|message| message.content == "PRIVATE REVIEWER CONTEXT"));
            assert!(!messages
                .iter()
                .any(|message| message.content == "PRIVATE IMPLEMENTER CONTEXT"));
            let read_id = format!("discussion-progress-read-{phase}");
            let post_id = format!("discussion-progress-post-{phase}");
            if messages
                .iter()
                .any(|message| message.tool_call_id.as_deref() == Some(post_id.as_str()))
            {
                LLMChunk::Token("Progress shared.".into())
            } else if let Some(read) = messages
                .iter()
                .find(|message| message.tool_call_id.as_deref() == Some(read_id.as_str()))
            {
                let history: Value = serde_json::from_str(&read.content)
                    .expect("Agent read its role and discussion");
                assert_eq!(history["you"]["role"], "Review boundary cases");
                if phase == "goal" {
                    assert!(
                        history["discussion"]["messages"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|message| message["post"]["text"]
                                == "Verify the shared review goal.")
                    );
                }
                discussion_call(
                    tool,
                    &post_id,
                    json!({"action":"post", "group_id":self.group,
                    "operation_id":Uuid::new_v4(), "text":update}),
                )
            } else {
                discussion_call(
                    tool,
                    &read_id,
                    json!({"action":"read","group_id":self.group,"after":0}),
                )
            }
        } else if let (Some(mention), Some(tool)) = (mention, tool) {
            assert!(mention.content.contains("Review boundary cases"));
            assert!(messages
                .iter()
                .any(|m| m.content == "PRIVATE REVIEWER CONTEXT"));
            assert!(!messages
                .iter()
                .any(|m| m.content.contains("PRIVATE IMPLEMENTER CONTEXT")));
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
                assert_eq!(implementer["role"], "Implement pagination");
                discussion_call(
                    tool,
                    "discussion-post",
                    json!({"action":"post", "group_id":self.group,
                    "operation_id":Uuid::new_v4(), "text":"@Implementer Try the same cursor twice."}),
                )
            } else {
                discussion_call(
                    tool,
                    "discussion-read",
                    json!({"action":"read", "group_id":self.group, "after":0}),
                )
            }
        } else if (mention.is_some() || proactive.is_some())
            && !messages
                .iter()
                .any(|message| message.tool_call_id.as_deref() == Some("find-discussion"))
        {
            let discovery = tools
                .iter()
                .find(|tool| tool.function.name == "discover_capabilities")
                .expect("the discussion tool is discoverable");
            discussion_call(
                discovery,
                "find-discussion",
                json!({"query":"discussion","kinds":["tool"],"limit":1}),
            )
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

#[test]
fn discussion_authoring_guidance_does_not_rewrite_a_detailed_handoff() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| actix_web::rt::System::new().block_on(exercise_detailed_handoff()))
        .unwrap()
        .join()
        .unwrap();
}

async fn exercise_detailed_handoff() {
    let group = Uuid::new_v4();
    let host = Host::start(group, &[("implementer", "PRIVATE IMPLEMENTER CONTEXT")]).await;
    let client = Client::new();
    response_json(client.post(host.owner_url("")).json(&json!({
        "operation_id":group, "title":"Detailed handoff",
        "settings":{"session_id":"implementer", "name":"Implementer", "role":"Explain the evidence"},
    }))).await;
    let root = host.state.discussions.root("implementer").await.unwrap();
    let mut context = ToolCtx::none("detailed-handoff");
    context.session_id = Some(Arc::from(root.id.as_str()));
    context.executing_caller = Some(Arc::new(SessionCallerReference::from(&root)));
    let text = concat!(
        "Pagination is ready for review; repeated cursors remain unverified.\n\n",
        "## Decisions\n- Preserve cursor identity.\n- Do not silently retry a failed assertion.\n\n",
        "## Evidence\nThe synthetic fixture passed 12 checks. No live-provider acceptance is claimed.\n\n",
        "## Risks and next action\nReviewer should inspect the repeated-cursor case. ",
        "详细交接保留证据、限制和下一步，不应截断。\n"
    );
    DiscussionTool(host.state.discussions.clone())
        .invoke(
            json!({"action":"post", "group_id":group, "operation_id":Uuid::new_v4(), "text":text}),
            context,
        )
        .await
        .unwrap();
    let room = response_json(client.get(host.owner_url(&format!("/{group}?after=0")))).await;
    assert_eq!(room["messages"].as_array().unwrap().len(), 1);
    assert_eq!(room["messages"][0]["post"]["text"], text);
    assert!(!room.to_string().contains("PRIVATE IMPLEMENTER CONTEXT"));
    host.server.stop(true).await;
    host.state.shutdown().await;
}

impl Host {
    async fn start(group: Uuid, sessions: &[(&str, &str)]) -> Self {
        Self::start_with_password(group, sessions, None).await
    }

    async fn start_with_password(
        group: Uuid,
        sessions: &[(&str, &str)],
        password: Option<&str>,
    ) -> Self {
        Self::start_with_provider(sessions, password, Arc::new(Reviewer { group })).await
    }

    async fn start_with_provider(
        sessions: &[(&str, &str)],
        password: Option<&str>,
        provider: Arc<dyn LLMProvider>,
    ) -> Self {
        const PROVIDER: &str = "openai";
        const MODEL: &str = "discussion-fixture";
        let home = tempfile::tempdir().unwrap();
        let workspace = home.path().canonicalize().unwrap();
        let mut config = bamboo_llm::Config::from_data_dir(Some(workspace.clone()));
        config.provider = PROVIDER.into();
        let state = if password.is_some() {
            Box::pin(AppState::new(home.path().into())).await.unwrap()
        } else {
            Box::pin(AppState::new_with_provider(
                home.path().into(),
                config,
                provider.clone(),
            ))
            .await
            .unwrap()
        };
        let state = web::Data::new(state);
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
        if let Some(password) = password {
            crate::handlers::settings::prepare_startup_access_password(
                &state,
                crate::server::StartupPassword::Set(password.to_owned()),
            )
            .await
            .unwrap()
            .unwrap()
            .save(&state)
            .await
            .unwrap();
        }
        let protected = password.is_some();
        let static_dir = workspace.join("frontend-fixture");
        if protected {
            std::fs::create_dir(&static_dir).unwrap();
            std::fs::write(
                static_dir.join("index.html"),
                "<html>Lotus guest entry</html>",
            )
            .unwrap();
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let app = state.clone();
        let server = HttpServer::new(move || {
            let app = App::new()
                .app_data(app.clone())
                .configure(crate::routes::configure_routes);
            if protected {
                app.app_data(crate::handlers::settings::RequireAccessPassword)
                    .service(actix_files::Files::new("/", &static_dir).index_file("index.html"))
            } else {
                app
            }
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
fn owner_activity_distinguishes_own_posts_from_incoming_posts() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| actix_web::rt::System::new().block_on(exercise_activity()))
        .unwrap()
        .join()
        .unwrap();
}

async fn exercise_activity() {
    let group = Uuid::new_v4();
    let other = Uuid::new_v4();
    let host = Host::start(
        group,
        &[("first", "discussion fixture"), ("second", "second room")],
    )
    .await;
    let client = Client::new();
    let activity_url = host.owner_url("/activity");
    assert_eq!(response_json(client.get(&activity_url)).await, json!([]));
    let mut expected = Vec::new();
    for (group_id, session) in [(group, "first"), (other, "second")] {
        let room = response_json(client.post(host.owner_url("")).json(&json!({
            "operation_id":group_id,
            "title":"Same discussion title",
            "settings":{"session_id":session,"name":"Reader","role":"Host"}
        })))
        .await;
        assert!(room["created_at"]
            .as_str()
            .is_some_and(|t| t.parse::<DateTime<Utc>>().is_ok()));
        assert_eq!(room["last_sequence"], 0);
        assert_eq!(room.get("last_message_at"), Some(&Value::Null));
        expected.push(json!({
            "group_id": group_id, "member_id": room["member"]["id"],
            "created_at":room["created_at"], "last_message_at":null,
            "last_sequence": 0, "last_incoming_sequence": 0
        }));
    }
    let summary = response_json(client.get(&activity_url)).await;
    assert_eq!(summary.as_array().unwrap().len(), 2);
    assert!(expected
        .iter()
        .all(|entry| summary.as_array().unwrap().contains(entry)));

    let post_url = host.owner_url(&format!("/{group}/messages"));
    let posted = response_json(client.post(&post_url).json(&json!({
        "operation_id":Uuid::new_v4(), "text":"A post from the Host reader"
    })))
    .await;
    expected[0]["last_message_at"] = posted["created_at"].clone();
    expected[0]["last_sequence"] = json!(1);
    let summary = response_json(client.get(&activity_url)).await;
    assert!(expected
        .iter()
        .all(|entry| summary.as_array().unwrap().contains(entry)));

    let binding = host.state.discussions.binding(group).await.unwrap();
    let reply = host
        .state
        .discussions
        .publish(
            &binding,
            AuthorKind::Agent,
            Post {
                operation_id: Uuid::new_v4(),
                text: "An Agent reply from the same binding".into(),
                mention: None,
                mentions: Vec::new(),
            },
        )
        .await
        .unwrap();
    let rooms = response_json(client.get(host.owner_url(""))).await;
    let room = rooms
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["group_id"] == json!(group))
        .unwrap();
    assert_eq!(room["created_at"], expected[0]["created_at"]);
    assert_eq!(room["last_message_at"], json!(reply.created_at));
    assert_eq!(room["last_sequence"], 2);
    assert!(room.get("messages").is_none());

    let posted = response_json(client.post(&post_url).json(&json!({
        "operation_id":Uuid::new_v4(), "text":"Another post from the Host reader"
    })))
    .await;
    expected[0]["last_message_at"] = posted["created_at"].clone();
    expected[0]["last_sequence"] = json!(3);
    expected[0]["last_incoming_sequence"] = json!(2);
    let res = expect_status(client.get(&activity_url), StatusCode::OK).await;
    assert_eq!(res.headers()["cache-control"], "no-store");
    let summary = res.json::<Vec<Value>>().await.unwrap();
    assert_eq!(summary.len(), 2);
    assert!(expected.iter().all(|entry| summary.contains(entry)));

    // Reopen a copy with pre-timestamp groups, one empty and one populated.
    let legacy = tempfile::tempdir().unwrap();
    let file = "discussions-v1.json";
    let mut data: Value =
        serde_json::from_slice(&std::fs::read(host._home.path().join(file)).unwrap()).unwrap();
    for room in data["groups"].as_object_mut().unwrap().values_mut() {
        room.as_object_mut().unwrap().remove("created_at").unwrap();
    }
    std::fs::write(legacy.path().join(file), serde_json::to_vec(&data).unwrap()).unwrap();
    let reopened = store::Store::new(legacy.path());
    let cold = serde_json::to_value(reopened.activity().await.unwrap()).unwrap();
    for entry in &mut expected {
        entry["created_at"] = Value::Null;
        assert!(cold.as_array().unwrap().contains(entry));
    }
}

#[test]
fn proactive_agent_reports_progress_on_join_and_without_mentions() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| actix_web::rt::System::new().block_on(exercise_proactive_participation()))
        .unwrap()
        .join()
        .unwrap();
}

async fn exercise_proactive_participation() {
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
    response_json(client.post(host.owner_url("")).json(&json!({
        "operation_id":group, "title":"Shared review",
        "settings":{"session_id":"implementer","name":"Implementer","role":"Build the change"}
    })))
    .await;
    let add_url = host.owner_url(&format!("/{group}/members"));
    let settings = json!({"session_id":"reviewer","name":"Reviewer","role":"Review boundary cases","auto_participate":true});
    let added = response_json(client.post(&add_url).json(&settings)).await;
    assert_eq!(added["local_members"][0]["auto_participate"], false);
    assert_eq!(added["local_members"][1]["auto_participate"], true);
    assert_eq!(
        response_json(client.post(&add_url).json(&settings)).await,
        added
    );
    let reviewer = added["local_members"][1]["member_id"].as_str().unwrap();
    let room = host.owner_url(&format!("/{group}"));
    let post_url = host.owner_url(&format!("/{group}/messages"));
    let wait_for_progress = |update: &'static str| {
        let client = &client;
        let room = &room;
        async move {
            tokio::time::timeout(Duration::from_secs(18), async {
                loop {
                    let page = response_json(client.get(room)).await;
                    if let Some(post) = page["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|entry| entry["post"]["text"] == update)
                    {
                        assert_eq!(post["kind"], "agent");
                        assert_eq!(post["author"]["id"], reviewer);
                        assert!(post["post"]["mention"].is_null());
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("Missing discussion update: {update}"));
        }
    };

    host.state.discussions.poll().await.unwrap();
    wait_for_progress("Review underway.").await;
    response_json(client.post(&post_url).json(&json!({
        "operation_id": Uuid::new_v4(), "text":"Verify the shared review goal."
    })))
    .await;
    host.state.discussions.poll().await.unwrap();
    wait_for_progress("Checked the shared goal.").await;
    host.state.discussions.poll().await.unwrap();
    let quiet = host
        .state
        .session_inbox
        .inspect("implementer")
        .await
        .unwrap();
    assert_eq!(
        quiet.pending + quiet.claimed,
        0,
        "the opted-out Agent stays idle through owner messages and peer progress"
    );

    let update = response_json(client.patch(format!("{add_url}/{reviewer}")).json(&json!({
        "role":"Review boundary cases","auto_participate":false
    })))
    .await;
    assert_eq!(update["local_members"][1]["auto_participate"], false);
    response_json(client.post(&post_url).json(&json!({
        "operation_id":Uuid::new_v4(), "text":"A new request after opt-out."
    })))
    .await;
    host.state.discussions.poll().await.unwrap();
    let page = response_json(client.get(&room)).await;
    assert_eq!(page["messages"].as_array().unwrap().len(), 4);
    let history = host
        .state
        .storage
        .load_session("reviewer")
        .await
        .unwrap()
        .unwrap();
    let notices: Vec<_> = history
        .messages
        .iter()
        .filter(|message| {
            message
                .content
                .starts_with("You joined this discussion as a proactive participant.")
                || message
                    .content
                    .starts_with("There is a new message from the owner in your discussion.")
        })
        .collect();
    assert_eq!(
        notices.len(),
        2,
        "peer progress and later opt-out messages generate no additional activation"
    );
    assert!(!page.to_string().contains("PRIVATE"));

    let mention = response_json(client.post(&post_url).json(&json!({
        "operation_id":Uuid::new_v4(), "text":"Queue a directed review request.",
        "mention":reviewer,
    })))
    .await;
    let mention_sequence = mention["sequence"].as_u64().unwrap();
    let reviewer_id = Uuid::parse_str(reviewer).unwrap();
    let reviewer_cursor = || {
        host.state.discussions.store.read(move |state| {
            Ok(state
                .group_bindings(group)
                .find(|binding| binding.member.id == reviewer_id)
                .unwrap()
                .delivery_cursor)
        })
    };
    host.state.discussions.poll().await.unwrap();
    assert_eq!(reviewer_cursor().await.unwrap(), mention_sequence);

    // Simulate an Inbox receipt surviving its cursor checkpoint across a setting change.
    response_json(client.patch(format!("{add_url}/{reviewer}")).json(&json!({
        "role":"Review boundary cases","auto_participate":true
    })))
    .await;
    host.state
        .discussions
        .store
        .update(move |state| {
            let binding = state
                .group_bindings_mut(group)
                .find(|binding| binding.member.id == reviewer_id)
                .unwrap();
            binding.delivery_cursor = mention_sequence - 1;
            Ok(())
        })
        .await
        .unwrap();
    let fresh = response_json(client.post(&post_url).json(&json!({
        "operation_id":Uuid::new_v4(), "text":"Continue the shared review."
    })))
    .await;
    host.state.discussions.poll().await.unwrap();
    assert!(reviewer_cursor().await.unwrap() >= fresh["sequence"].as_u64().unwrap());
    host.server.stop(true).await;
}

#[test]
fn one_post_delivers_distinct_role_snapshots_to_all_mentioned_roots() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| actix_web::rt::System::new().block_on(exercise_multiple_mentions()))
        .unwrap()
        .join()
        .unwrap();
}

async fn exercise_multiple_mentions() {
    let group = Uuid::new_v4();
    let host = Host::start(
        group,
        &[
            ("implementer", "Private implementation"),
            ("reviewer", "Private review"),
        ],
    )
    .await;
    let client = Client::new();
    let created = response_json(client.post(host.owner_url("")).json(&json!({
        "operation_id":group, "title":"Joint review",
        "settings":{"session_id":"implementer","name":"Implementer","role":"Implement the change"}
    })))
    .await;
    let members_url = host.owner_url(&format!("/{group}/members"));
    let added = response_json(client.post(&members_url).json(&json!({
        "session_id":"reviewer","name":"Reviewer","role":"Check compatibility"
    })))
    .await;
    let implementer = &created["member"]["id"];
    let reviewer = &added["local_members"][1]["member_id"];
    let post_url = host.owner_url(&format!("/{group}/messages"));
    let send = |mentions: Value| {
        client.post(&post_url).json(&json!({
            "operation_id":Uuid::new_v4(),"text":"Verify the shared result.","mentions":mentions
        }))
    };
    expect_status(
        send(json!([implementer, implementer])),
        StatusCode::BAD_REQUEST,
    )
    .await;
    expect_status(
        send(json!([implementer, Uuid::new_v4()])),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let operation = json!({
        "operation_id":Uuid::new_v4(),"text":"Verify the shared result.","mentions":[reviewer, implementer]
    });
    let post = response_json(client.post(&post_url).json(&operation)).await;
    assert_eq!(post["sequence"], 1);
    assert_eq!(post["mention_members"][0]["name"], "Reviewer");
    assert_eq!(post["mention_members"][1]["name"], "Implementer");
    assert_eq!(
        post,
        response_json(client.post(&post_url).json(&operation)).await
    );
    response_json(
        client
            .patch(format!("{members_url}/{}", reviewer.as_str().unwrap()))
            .json(&json!({"role":"Updated role"})),
    )
    .await;
    host.state.discussions.poll().await.unwrap();
    host.state.discussions.poll().await.unwrap();
    for (session, role) in [
        ("implementer", "Implement the change"),
        ("reviewer", "Check compatibility"),
    ] {
        let queue = host.state.session_inbox.claim(session, 8).await.unwrap();
        assert_eq!(queue.len(), 1, "one entry in the private Inbox");
        let content = queue[0].envelope.to_provider_message().unwrap().content;
        assert!(content.contains(&format!("\"recipient_role\":\"{role}\"")));
        assert!(!content.contains("Updated role"));
    }
    host.server.stop(true).await;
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
    let denied = actix_web::test::try_call_service(&app, remote_request)
        .await
        .expect_err("the discussion scope must require owner access");
    assert_eq!(
        denied.as_response_error().status_code(),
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
    assert_eq!(added["created_at"], created["created_at"]);
    assert_eq!(added["last_sequence"], 0);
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
    assert_eq!(changed["created_at"], created["created_at"]);
    assert_eq!(changed["last_message_at"], Value::Null);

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
    host.state.discussions.poll().await.unwrap();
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
                assert_eq!(
                    messages[2]["post"]["text"],
                    "@Implementer Try the same cursor twice."
                );
                assert_eq!(
                    messages[2]["mention_members"][0]["id"],
                    created["member"]["id"]
                );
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
    host.state.discussions.poll().await.unwrap();
    host.state.discussions.poll().await.unwrap();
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
    host.state
        .discussions
        .store
        .update(move |state| {
            state.bindings.get_mut(&group).unwrap().delivery_cursor = 0;
            Ok(())
        })
        .await
        .unwrap();
    host.state.discussions.poll().await.unwrap();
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
    host.state.discussions.poll().await.unwrap();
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

#[test]
fn discussion_guest_http_authority_is_room_scoped_and_persisted() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| actix_web::rt::System::new().block_on(exercise_guest_discussion()))
        .unwrap()
        .join()
        .unwrap();
}

async fn expect_status(request: reqwest::RequestBuilder, status: StatusCode) -> reqwest::Response {
    let response = request.send().await.unwrap();
    assert_eq!(
        response.status(),
        status,
        "request to {}",
        response.url().path()
    );
    response
}

async fn exercise_guest_discussion() {
    let group = Uuid::new_v4();
    let other = Uuid::new_v4();
    let host = Host::start_with_password(
        group,
        &[
            ("owner", "private owner context"),
            ("other", "private rival context"),
        ],
        Some("discussion-fixture-password"),
    )
    .await;
    let client = Client::new();
    let cookie = expect_status(
        client
            .post(format!("{}/api/v1/bamboo/access/verify", host.origin))
            .json(&json!({"password":"discussion-fixture-password"})),
        StatusCode::OK,
    )
    .await
    .headers()["set-cookie"]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let owner_post = |path: &str| client.post(host.owner_url(path)).header("cookie", &cookie);
    for (id, session, title) in [
        (group, "owner", "Shared notes"),
        (other, "other", "Private room"),
    ] {
        response_json(owner_post("").json(&json!({
            "operation_id":id,
            "title":title,
            "settings":{"session_id":session,"name":"Owner", "role":"Host"}
        })))
        .await;
    }
    response_json(owner_post(&format!("/{group}/messages")).json(&json!({
        "operation_id":Uuid::new_v4(), "text":"Public group history", "mention":null
    })))
    .await;

    let url = |id, path: &str| format!("{}/api/guest/v1/discussions/{id}{path}", host.origin);
    for (accept_language, expected_language) in [
        (None, "en"),
        (Some("en;q=0.5, fr-FR"), "fr"),
        (Some("zh-CN"), "zh-CN"),
        (Some("zh-TW"), "zh-TW"),
        (Some("ja-JP"), "ja"),
        (Some("hi-IN"), "hi"),
    ] {
        let request = client
            .get(format!("{}/?discussion=guest", host.origin))
            .header("accept", "text/markdown");
        let request = match accept_language {
            Some(language) => request.header("accept-language", language),
            None => request,
        };
        let markdown = expect_status(request, StatusCode::OK).await;
        assert_eq!(markdown.headers()["content-language"], expected_language);
        assert!(markdown.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/markdown"));
        let guide = markdown.text().await.unwrap();
        for field in [
            "`post.mention`",
            "`post.mentions`",
            "`mention_members[].id`",
        ] {
            assert!(
                guide.contains(field),
                "{expected_language} guide omitted {field}"
            );
        }
    }
    let browser_entry = expect_status(
        client
            .get(format!("{}/?discussion=guest", host.origin))
            .header("accept", "text/html"),
        StatusCode::OK,
    )
    .await;
    assert!(browser_entry
        .text()
        .await
        .unwrap()
        .contains("Lotus guest entry"));

    let read_share = json!({"read":true,"post":false,"invite":true});
    let read_only = json!({"read":true,"post":false,"invite":false});
    let read_post = json!({"read":true,"post":true,"invite":false});
    let owner_invite = response_json(
        owner_post(&format!("/{group}/guest-invites")).json(&json!({"permissions":read_share})),
    )
    .await;
    let code = owner_invite["code"].as_str().unwrap();
    let candidate = |name: &str| {
        client
            .post(url(group, "/join"))
            .json(&json!({"code":code,"name":name,"kind":"human"}))
    };
    let (one, two) = tokio::join!(candidate("Reader").send(), candidate("Other reader").send());
    let mut responses = [one.unwrap(), two.unwrap()];
    responses.sort_by_key(|response| response.status());
    assert_eq!(responses[0].status(), StatusCode::CREATED);
    assert_eq!(responses[1].status(), StatusCode::NOT_FOUND);
    let [joined, _] = responses;
    let member: Value = joined.json().await.unwrap();
    let token = member["token"].as_str().unwrap();
    let member_id = member["member"]["id"].as_str().unwrap();
    assert_eq!(member["member"]["role"], "");
    assert_eq!(member["permissions"], read_share);
    assert_eq!(member["member"]["guest_kind"], "human");
    expect_status(
        client.get(host.owner_url("/activity")).bearer_auth(token),
        StatusCode::UNAUTHORIZED,
    )
    .await;

    expect_status(
        client
            .post(host.owner_url(&format!("/{group}/manage")))
            .bearer_auth(token)
            .json(&json!({"revision":0,"operation":{"action":"archive"}})),
        StatusCode::UNAUTHORIZED,
    )
    .await;

    let first = host.state.discussions.store.for_guest().unwrap();
    let second = host.state.discussions.store.for_guest().unwrap();
    expect_status(
        client.get(url(group, "")).bearer_auth(token),
        StatusCode::TOO_MANY_REQUESTS,
    )
    .await;
    drop((first, second));

    let page = response_json(client.get(url(group, "?after=0")).bearer_auth(token)).await;
    let timeline = serde_json::to_string(&page).unwrap();
    assert!(timeline.contains("Public group history"));
    for secret in [
        "session_id",
        "session_birth",
        "local_members",
        "private owner context",
        "Private room",
    ] {
        assert!(!timeline.contains(secret), "unexpected metadata: {secret}");
    }
    expect_status(
        client.get(url(other, "?after=0")).bearer_auth(token),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    expect_status(
        client.get(url(group, "")).bearer_auth(code),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    expect_status(
        client
            .get(format!("{}/api/v1/history/owner", host.origin))
            .bearer_auth(token)
            .header("cookie", &cookie),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    let send = |credential: &str| client.post(url(group, "/messages")).bearer_auth(credential);
    let post = json!({"operation_id":Uuid::new_v4(),"text":"Agent follow-up","mention":member_id});
    expect_status(send(token).json(&post), StatusCode::FORBIDDEN).await;
    let delegate = |permissions: &Value| {
        client
            .post(url(group, "/invites"))
            .bearer_auth(token)
            .json(&json!({"permissions": permissions}))
    };
    expect_status(delegate(&read_share), StatusCode::FORBIDDEN).await;
    expect_status(delegate(&read_post), StatusCode::FORBIDDEN).await;
    let new_link: Value = expect_status(delegate(&read_only), StatusCode::CREATED)
        .await
        .json()
        .await
        .unwrap();
    let pending: Value = expect_status(delegate(&read_only), StatusCode::CREATED)
        .await
        .json()
        .await
        .unwrap();
    let redeem = |invite: &Value| {
        client
            .post(url(group, "/join"))
            .json(&json!({"code":invite["code"],"name":"Reviewer","kind":"agent"}))
    };
    let agent: Value = expect_status(redeem(&new_link), StatusCode::CREATED)
        .await
        .json()
        .await
        .unwrap();
    let agent_token = agent["token"].as_str().unwrap();
    let agent_id = agent["member"]["id"].as_str().unwrap();
    assert_ne!(agent_id, member_id);
    assert_eq!(agent["member"]["role"], "");
    assert_eq!(agent["permissions"], read_only);
    let owner_session = host.state.discussions.root("owner").await.unwrap();
    let roster = host
        .state
        .discussions
        .roster_for_session(group, &owner_session)
        .await
        .unwrap();
    for (id, kind) in [
        (member_id, AuthorKind::Human),
        (agent_id, AuthorKind::Agent),
    ] {
        let id = Uuid::parse_str(id).unwrap();
        assert!(roster
            .members
            .iter()
            .any(|member| member.id == id && member.kind == Some(kind)));
    }
    expect_status(
        client
            .post(url(group, "/invites"))
            .bearer_auth(agent_token)
            .json(&json!({"permissions":read_only})),
        StatusCode::FORBIDDEN,
    )
    .await;

    let update = |id: &str| {
        client
            .patch(host.owner_url(&format!("/{group}/guests/{id}")))
            .header("cookie", &cookie)
    };
    let owner_id = host
        .state
        .discussions
        .binding(group)
        .await
        .unwrap()
        .member
        .id;
    let directed = json!({
        "operation_id":Uuid::new_v4(), "text":"Agent follow-up", "mentions":[member_id, owner_id]
    });
    response_json(update(agent_id).json(&json!({"role":"Reviewer",
        "permissions":{"read":false,"post":true,"invite":false}})))
    .await;
    expect_status(send(agent_token).json(&directed), StatusCode::FORBIDDEN).await;
    let text_only = json!({"operation_id":Uuid::new_v4(),"text":"@Owner Please check this."});
    let undirected = response_json(send(agent_token).json(&text_only)).await;
    assert!(undirected["mention_members"].is_null());

    response_json(update(agent_id).json(&json!({"role":"Reviewer", "permissions":read_post})))
        .await;
    let sent = response_json(send(agent_token).json(&directed)).await;
    assert_eq!(sent["author"]["id"], agent_id);
    assert_eq!(sent["author"]["role"], "Reviewer");
    assert_eq!(sent["kind"], "agent");
    assert_eq!(sent["post"]["mentions"], directed["mentions"]);
    assert_eq!(sent, response_json(send(agent_token).json(&directed)).await);

    let reader = member["member"]["name"].as_str().unwrap();
    let inferred = json!({
        "operation_id":Uuid::new_v4(),
        "text":format!("@Host and @{reader}, please check this one.")
    });
    let addressed = response_json(send(agent_token).json(&inferred)).await;
    assert!(addressed["post"]["mention"].is_null());
    assert!(addressed["post"]["mentions"].is_null());
    assert_eq!(addressed["mention_members"][0]["id"], owner_id.to_string());
    assert_eq!(addressed["mention_members"][0]["role"], "Host");
    assert_eq!(addressed["mention_members"][1]["id"], member_id);
    let after = addressed["sequence"].as_u64().unwrap() - 1;
    let received = response_json(
        client
            .get(url(group, &format!("?after={after}")))
            .bearer_auth(token),
    )
    .await;
    assert_eq!(
        received["messages"].as_array().unwrap().as_slice(),
        std::slice::from_ref(&addressed)
    );
    assert_eq!(
        addressed,
        response_json(send(agent_token).json(&inferred)).await
    );
    assert_eq!(
        undirected,
        response_json(send(agent_token).json(&text_only)).await
    );
    response_json(update(agent_id).json(&json!({"role":"Reviewer",
        "permissions":{"read":false,"post":true,"invite":false}})))
    .await;
    expect_status(send(agent_token).json(&inferred), StatusCode::FORBIDDEN).await;

    response_json(update(member_id).json(&json!({"role":"", "permissions":read_only}))).await;
    expect_status(redeem(&pending), StatusCode::NOT_FOUND).await;
    let reopened = Discussions::new(
        host._home.path(),
        host.state.discussions.storage.clone(),
        host.state.discussions.inbox.clone(),
        host.state.discussions.activation.clone(),
    );
    let saved = reopened
        .guest_membership(group, agent_token.to_owned())
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(saved).unwrap()["member"]["role"],
        "Reviewer"
    );
    let stored = std::fs::read_to_string(host._home.path().join("discussions-v1.json")).unwrap();
    assert!(!stored.contains(agent_token));
    assert!(!stored.contains(code));

    expect_status(
        client
            .delete(host.owner_url(&format!("/{group}/guests/{agent_id}")))
            .header("cookie", &cookie),
        StatusCode::NO_CONTENT,
    )
    .await;
    expect_status(send(agent_token).json(&post), StatusCode::UNAUTHORIZED).await;
    expect_status(
        client.get(url(group, "")).bearer_auth(agent_token),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    let page = response_json(client.get(url(group, "?after=0")).bearer_auth(token)).await;
    assert_eq!(page["messages"].as_array().unwrap().len(), 4);
    assert_eq!(page["members"].as_array().unwrap().len(), 2);
    host.server.stop(true).await;
}
