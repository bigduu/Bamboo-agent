use std::sync::Mutex;

use actix_web::HttpServer;
use bamboo_storage::local_chat::{self, Position, Store};
use tokio_tungstenite::connect_async;

use super::*;

const MODEL: &str = "gpt-4.1-mini";
const ROOT_PROMPT: &str = "Please delegate a task and report its answer.";
const CHILD_PROMPT: &str = "report the fixture label";
const CHILD_RESULT: &str = "child-verified-42";
const PRELUDE: &str = "Delegating. ";
const FINAL: &str = "The child verified the label.";
const CALL: &str = "fixture-tool-call";
const WAIT: Duration = Duration::from_secs(20);

#[derive(Default)]
struct Upstream {
    calls: Mutex<Vec<(Turn, Value)>>,
    child_started: Notify,
    finish_child: Notify,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Turn {
    Request,
    Child,
    Synthesis,
    Background,
}

async fn mock_model(body: web::Json<Value>, upstream: web::Data<Upstream>) -> HttpResponse {
    let body = body.into_inner();
    let messages = body["messages"].as_array().unwrap();
    let turn = if messages
        .iter()
        .any(|message| message["tool_call_id"] == CALL)
    {
        Turn::Synthesis
    } else if messages
        .iter()
        .any(|message| message["content"] == ROOT_PROMPT)
    {
        Turn::Request
    } else if messages
        .iter()
        .any(|message| message["content"].to_string().contains(CHILD_PROMPT))
    {
        Turn::Child
    } else {
        Turn::Background
    };
    upstream.calls.lock().unwrap().push((turn, body));
    let frame = |delta: Value| {
        web::Bytes::from(format!(
            "data: {}\n\n",
            json!({"id":"fixture","model":MODEL,"choices":[{"index":0,"delta":delta}]}),
        ))
    };
    let frames = async_stream::stream! {
        match turn {
            Turn::Request => {
                yield Ok::<_, std::io::Error>(frame(json!({"content":PRELUDE})));
                yield Ok(frame(json!({"tool_calls":[{
                    "index":0,"id":CALL,"type":"function",
                    "function":{"name":"SubAgent","arguments":"{\"message\":\""}
                }]})));
                yield Ok(frame(json!({"tool_calls":[{
                    "index":0,"function":{"arguments":format!("{CHILD_PROMPT}\"}}")}
                }]})));
            }
            Turn::Child => {
                upstream.child_started.notify_one();
                upstream.finish_child.notified().await;
                yield Ok(frame(json!({"content":CHILD_RESULT})));
            }
            Turn::Synthesis => yield Ok(frame(json!({"content":FINAL}))),
            Turn::Background => yield Ok(frame(json!({"content":"fixture maintenance response"}))),
        }
        yield Ok(web::Bytes::from_static(b"data: [DONE]\n\n"));
    };
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .streaming(frames)
}

async fn serve(
    home: &std::path::Path,
) -> (
    web::Data<AppState>,
    u16,
    actix_web::dev::ServerHandle,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let state = AppState::new(home.to_path_buf())
        .await
        .unwrap()
        .into_http_data();
    let (listener, port) = test_listener();
    let server = build_h1_server(
        {
            let state = state.clone();
            move || {
                App::new()
                    .app_data(state.clone())
                    .configure(configure_routes)
            }
        },
        vec![listener],
        1,
        None,
    )
    .unwrap();
    let handle = server.handle();
    (state, port, handle, tokio::spawn(server))
}

fn records(home: &std::path::Path, id: &str) -> Vec<Value> {
    std::fs::read_to_string(home.join("local-chats").join(format!("{id}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[actix_web::test]
async fn local_chat_writes_back_one_actor_result_and_reopens_without_dispatching_again() {
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_max_level(tracing::Level::WARN)
        .try_init();
    let upstream = web::Data::new(Upstream::default());
    let (listener, upstream_port) = test_listener();
    let gateway = HttpServer::new({
        let upstream = upstream.clone();
        move || {
            App::new()
                .app_data(upstream.clone())
                .route("/v1/chat/completions", web::post().to(mock_model))
        }
    })
    .workers(1)
    .disable_signals()
    .listen(listener)
    .unwrap()
    .run();
    let gateway_handle = gateway.handle();
    let gateway_join = tokio::spawn(gateway);
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.json"),
        json!({
            "provider":"openai",
            "default_provider_instance":"openai",
            "provider_instances":{"openai":{"provider_type":"openai","enabled":true,
                "api_key":"fixture","base_url":format!("http://127.0.0.1:{upstream_port}/v1"),
                "model":MODEL,"runtime_models":[MODEL]}},
            "defaults":{"chat":{"provider":"openai","model":MODEL}},
        "memory":{"auto_dream_enabled":false},
            "features":{"provider_model_ref":true,"chat_ultra_by_default":false}
        })
        .to_string(),
    )
    .unwrap();

    let (state, port, handle, join) = serve(home.path()).await;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    let message_id = uuid::Uuid::new_v4();
    let id = local_chat::session_id(message_id);
    let request = json!({
        "message_id":message_id, "message":ROOT_PROMPT,
        "model_ref":{"provider":"openai","model":MODEL}
    });
    let send = |port| {
        http.post(format!("http://127.0.0.1:{port}/api/v1/chat"))
            .header("Bamboo-Chat-Mode", "local-jsonl")
            .json(&request)
    };
    let history_url = |port| format!("http://127.0.0.1:{port}/api/v1/sessions/{id}/history");
    let store = Store::new(home.path());
    let writer = store.open_writer(&id, Position::default()).unwrap();
    assert_eq!(send(port).send().await.unwrap().status(), 200);

    let (mut socket, _) = connect_async(format!("ws://127.0.0.1:{port}/v2/stream"))
        .await
        .unwrap();
    socket
        .send(Message::Text(r#"{"type":"hello"}"#.into()))
        .await
        .unwrap();
    socket
        .send(Message::Text(
            json!({"type":"subscribe","ch":format!("agent.{id}")})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        while let Some(frame) = socket.next().await {
            let Message::Text(frame) = frame.unwrap() else {
                continue;
            };
            let frame: Value = serde_json::from_str(&frame).unwrap();
            if frame["event"]["content"] == PRELUDE {
                return;
            }
        }
        panic!("no live text before dispatch");
    })
    .await
    .unwrap();
    assert!(records(home.path(), &id).is_empty());
    assert_eq!(
        upstream.calls.lock().unwrap().len(),
        1,
        "Actor waits for a committed intent"
    );
    drop(writer);

    tokio::time::timeout(WAIT, upstream.child_started.notified())
        .await
        .expect("native Actor dispatched the Child");
    let (writer, task_id) = tokio::time::timeout(WAIT, async {
        loop {
            let log = store.load(&id).unwrap();
            if let Ok(writer) = store.open_writer(&id, log.position()) {
                break (
                    writer,
                    log.turns[0]
                        .delegation
                        .as_ref()
                        .unwrap()
                        .task_id
                        .to_string(),
                );
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(records(home.path(), &id)[1]["task_id"], task_id);
    upstream.finish_child.notify_one();

    tokio::time::timeout(WAIT, async {
        let mut saw_final = false;
        while let Some(frame) = socket.next().await {
            let Message::Text(frame) = frame.unwrap() else {
                continue;
            };
            let frame: Value = serde_json::from_str(&frame).unwrap();
            assert_ne!(frame["event"]["type"], "session_history_committed");
            assert_ne!(frame["event"]["type"], "error", "frame {frame}");
            saw_final |= frame["event"]["content"] == FINAL;
            if frame["event"]["type"] == "complete" {
                assert!(saw_final);
                return;
            }
        }
        panic!("no synthesized terminal response while the journal is locked");
    })
    .await
    .unwrap();
    let prefix = records(home.path(), &id);
    assert_eq!(prefix.len(), 2);
    assert_eq!(prefix[1]["type"], "delegation_requested");
    let child = state.storage.load_session(&task_id).await.unwrap().unwrap();
    assert_eq!(child.parent_session_id.as_deref(), Some(id.as_str()));
    assert_eq!(child.last_run_status().as_deref(), Some("completed"));
    let parent = state.storage.load_session(&id).await.unwrap().unwrap();
    assert!(
        parent.messages.is_empty(),
        "the Actor lineage stub owns no Chat messages"
    );

    let cleanup: Value = http
        .post(format!("http://127.0.0.1:{port}/api/v1/sessions/cleanup"))
        .json(&json!({"mode":"empty", "keep_pinned":false}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let deleted = cleanup["deleted_session_ids"].as_array().unwrap();
    assert!(!deleted
        .iter()
        .any(|removed| removed == &id || removed == &task_id));
    assert!(state
        .storage
        .load_session(&task_id)
        .await
        .unwrap()
        .is_some());

    // Stop the old host with the result write blocked. Reopen the exact durable
    // prefix: committed Child, no JSONL result or parent completion.
    drop(socket);
    stop_server(handle, join).await;
    state.shutdown().await;
    drop(state);
    drop(writer);
    assert_eq!(records(home.path(), &id), prefix);
    tokio::time::timeout(WAIT, async {
        while store.claim_host().is_err() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the first host released the journal");

    let (state, port, handle, join) = serve(home.path()).await;
    state.config.write().await.tools.disabled = vec!["default::SubAgent".into()];
    tokio::time::timeout(WAIT, async {
        loop {
            let response = http
                .get(history_url(port))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            let saved = response.headers()["bamboo-history-persistence"] == "saved";
            let view: Value = response.json().await.unwrap();
            if saved && view["messages"].as_array().unwrap().len() == 2 {
                assert_eq!(view["messages"][1]["content"], format!("{PRELUDE}{FINAL}"));
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("opening history restores synthesis from the existing Child");
    assert_eq!(send(port).send().await.unwrap().status(), 200);
    let journal = records(home.path(), &id);
    assert_eq!(journal.len(), 4);
    assert_eq!(&journal[..2], prefix);
    assert_eq!(journal[2]["type"], "delegation_finished");
    assert_eq!(journal[2]["task_id"], task_id);
    assert_eq!(
        journal[2]["result"],
        json!({"status":"completed","content":CHILD_RESULT})
    );
    assert_eq!(journal[3]["outcome"]["assistant"]["content"], FINAL);
    let restored_child = state.storage.load_session(&task_id).await.unwrap().unwrap();
    assert_eq!(
        restored_child.child_launch_generation(),
        child.child_launch_generation()
    );
    assert_eq!(
        restored_child
            .agent_runtime_state
            .as_ref()
            .map(|state| &state.run_id),
        child
            .agent_runtime_state
            .as_ref()
            .map(|state| &state.run_id)
    );
    assert!(state
        .storage
        .load_session(&id)
        .await
        .unwrap()
        .unwrap()
        .messages
        .is_empty());
    {
        let calls = upstream.calls.lock().unwrap();
        let turn_calls: Vec<_> = calls
            .iter()
            .filter(|(turn, _)| *turn != Turn::Background)
            .collect();
        assert_eq!(
            turn_calls.iter().map(|(turn, _)| *turn).collect::<Vec<_>>(),
            [Turn::Request, Turn::Child, Turn::Synthesis, Turn::Synthesis]
        );
        assert!(turn_calls[1].1["tools"]
            .as_array()
            .is_none_or(Vec::is_empty));
        let initial_tools = turn_calls[0].1["tools"].as_array().unwrap();
        assert_eq!(initial_tools.len(), 1);
        assert_eq!(initial_tools[0]["function"]["name"], "SubAgent");
        for (_, body) in &turn_calls[2..] {
            assert_eq!(body["tools"], turn_calls[0].1["tools"]);
            let messages = body["messages"].as_array().unwrap();
            assert_eq!(messages[messages.len() - 2]["tool_calls"][0]["id"], CALL);
            assert_eq!(messages.last().unwrap()["tool_call_id"], CALL);
            assert_eq!(messages.last().unwrap()["content"], CHILD_RESULT);
        }
    }
    let response = http
        .delete(format!("http://127.0.0.1:{port}/api/v1/sessions/{id}"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());
    assert!(state
        .storage
        .load_session(&task_id)
        .await
        .unwrap()
        .is_none());
    // The provider still sends a tool call even though the schema is absent.
    let denied_message_id = uuid::Uuid::new_v4();
    let denied_id = local_chat::session_id(denied_message_id);
    http.post(format!("http://127.0.0.1:{port}/api/v1/chat"))
        .header("Bamboo-Chat-Mode", "local-jsonl")
        .json(&json!({
            "message_id":denied_message_id, "message":ROOT_PROMPT,
            "model_ref":{"provider":"openai","model":MODEL}
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            if store
                .load(&denied_id)
                .is_ok_and(|log| log.turns.first().is_some_and(|turn| turn.outcome.is_some()))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the host settles the disabled tool call");
    let denied = records(home.path(), &denied_id);
    assert_eq!(denied.len(), 2, "no delegation intent or result");
    assert_eq!(
        denied[1]["outcome"]["message"],
        "SubAgent is disabled for this chat."
    );
    assert!(state
        .storage
        .load_session(&denied_id)
        .await
        .unwrap()
        .is_none());
    {
        let calls = upstream.calls.lock().unwrap();
        let (turn, body) = calls
            .iter()
            .rfind(|(turn, _)| *turn != Turn::Background)
            .unwrap();
        assert_eq!(*turn, Turn::Request);
        assert!(body["tools"].as_array().is_none_or(Vec::is_empty));
    }
    state.config.write().await.tools.disabled.clear();

    // Stop a separate Child while its response is blocked upstream.
    let message_id = uuid::Uuid::new_v4();
    let stopped_id = local_chat::session_id(message_id);
    http.post(format!("http://127.0.0.1:{port}/api/v1/chat"))
        .header("Bamboo-Chat-Mode", "local-jsonl")
        .header("Bamboo-Chat-Message-Id", message_id.to_string())
        .json(&json!({"message":ROOT_PROMPT,"model_ref":{"provider":"openai","model":MODEL}}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::timeout(WAIT, upstream.child_started.notified())
        .await
        .expect("native Actor started the Child that will be stopped");
    let task_id = records(home.path(), &stopped_id)[1]["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    http.post(format!("http://127.0.0.1:{port}/api/v1/stop/{stopped_id}"))
        .header("Bamboo-Run-Id", message_id.to_string())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let child = state
                .storage
                .load_runtime_control_plane(&task_id)
                .await
                .unwrap()
                .unwrap();
            if child.last_run_status().as_deref() == Some("cancelled")
                && records(home.path(), &stopped_id).len() == 4
            {
                assert!(child.recoverable_child_launch_generation().is_none());
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Stop cancels the Actor Child and journals the parent outcome");
    let stopped = records(home.path(), &stopped_id);
    assert_eq!(stopped[2]["task_id"], task_id);
    assert_eq!(stopped[2]["result"]["status"], "cancelled");
    assert_eq!(stopped[3]["outcome"]["status"], "cancelled");

    stop_server(handle, join).await;
    state.shutdown().await;
    stop_server(gateway_handle, gateway_join).await;
}

#[actix_web::test]
async fn local_chat_settles_recovered_delegation_without_the_saved_model() {
    use bamboo_agent_core::tools::{FunctionCall, ToolCall};
    use bamboo_agent_core::Message as ChatMessage;
    use bamboo_domain::{ProviderModelRef, TokenUsage};
    use bamboo_storage::local_chat::{Input, Transcript};

    let home = tempfile::tempdir().unwrap();
    let message_id = uuid::Uuid::new_v4().to_string();
    let id = local_chat::session_id(uuid::Uuid::parse_str(&message_id).unwrap());
    let task_id = uuid::Uuid::new_v4();
    let mut log = Transcript::default();
    let mut user = ChatMessage::user(ROOT_PROMPT);
    user.id.clone_from(&message_id);
    let input = log
        .accept(
            &id,
            Input {
                user,
                receipt_digest: "original-receipt".into(),
                model_ref: ProviderModelRef::new("removed-provider", "removed-model"),
                reasoning_effort: None,
                system_prompt: String::new(),
                enhance_prompt: String::new(),
            },
        )
        .unwrap();
    let assignment = ChatMessage::assistant(
        "",
        Some(vec![ToolCall {
            id: CALL.into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "SubAgent".into(),
                arguments: "{}".into(),
            },
        }]),
    );
    let intent = log
        .request_delegation(&id, message_id, task_id, assignment, TokenUsage::default())
        .unwrap();
    let store = Store::new(home.path());
    let mut writer = store.open_writer(&id, Position::default()).unwrap();
    writer.append(&input).unwrap();
    writer.append(&intent).unwrap();
    drop(writer);

    let (state, port, handle, join) = serve(home.path()).await;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    let history = format!("http://127.0.0.1:{port}/api/v1/sessions/{id}/history");
    http.get(history)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let lines = records(home.path(), &id);
            if lines.len() == 4 {
                assert_eq!(lines[2]["task_id"], task_id.to_string());
                assert_eq!(lines[2]["result"]["status"], "unavailable");
                assert_eq!(lines[3]["outcome"]["status"], "error");
                assert_eq!(
                    lines[3]["outcome"]["message"],
                    "The saved local chat model is unavailable"
                );
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the persisted turn is no longer stuck pending");
    stop_server(handle, join).await;
    state.shutdown().await;
}
