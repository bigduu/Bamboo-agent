use std::{
    net::TcpListener,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use actix_web::{web, App, HttpRequest, HttpResponse};
use futures::{SinkExt, StreamExt};
use native_tls::TlsConnector;
use serde_json::{json, Value};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::Notify,
};
use tokio_native_tls::TlsConnector as TokioTlsConnector;
use tokio_tungstenite::{
    connect_async_tls_with_config,
    tungstenite::{client::IntoClientRequest, Message},
    Connector, MaybeTlsStream,
};

use super::h1::build_h1_server;
use super::tls::{build_rustls_config, test_support::gen_self_signed};
use super::WebService;
use crate::{routes::configure_routes, AppState};
use bamboo_config::TlsConfig;
use bamboo_domain::ledger::{LedgerRecordChange, LedgerRecordChangeKind};
use bamboo_engine::events::change_feed::ChangeEvent;

mod local_chat_delegation;
mod session_content_search;
mod single_chat;

async fn serve_chat_host(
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
        None,
    )
    .unwrap();
    let handle = server.handle();
    (state, port, handle, tokio::spawn(server))
}

#[test]
fn test_web_service_lifecycle() {
    let temp_dir = tempfile::tempdir().expect("failed to create temp dir");
    let ws = WebService::new(temp_dir.path().to_path_buf());
    assert!(!ws.is_running());
}

fn test_listener() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("ephemeral test listener");
    listener
        .set_nonblocking(true)
        .expect("listener must be nonblocking");
    let port = listener.local_addr().expect("listener address").port();
    (listener, port)
}

async fn stop_server(
    handle: actix_web::dev::ServerHandle,
    join: tokio::task::JoinHandle<std::io::Result<()>>,
) {
    handle.stop(false).await;
    join.await
        .expect("server task joins")
        .expect("server exits cleanly");
}

async fn ledger_events_before_marker(
    mut response: reqwest::Response,
    marker: &str,
) -> Vec<(u64, LedgerRecordChange)> {
    let mut pending = Vec::new();
    let mut changes = Vec::new();
    while let Some(chunk) = response.chunk().await.expect("read account SSE chunk") {
        pending.extend_from_slice(&chunk);
        while let Some(end) = pending.iter().position(|byte| *byte == b'\n') {
            let line = pending.drain(..=end).collect::<Vec<_>>();
            let Some(data) = line.strip_prefix(b"data: ") else {
                continue;
            };
            let data = std::str::from_utf8(data).unwrap().trim();
            if data == "[KEEPALIVE]" {
                continue;
            }
            let event: ChangeEvent = serde_json::from_str(data).expect("account change frame");
            if event.session_id.as_deref() == Some(marker) {
                return changes;
            }
            if let bamboo_agent_core::AgentEvent::LedgerRecordChanged { change } = event.event {
                changes.push((event.seq, change));
            }
        }
    }
    panic!("account feed ended before {marker}");
}

fn ledger_change_from_http(document: &Value, kind: LedgerRecordChangeKind) -> LedgerRecordChange {
    let record = &document["record"];
    LedgerRecordChange {
        record_id: record["id"].as_str().unwrap().to_owned(),
        scope: serde_json::from_value(record["scope"].clone()).unwrap(),
        project_key: record["project_key"].as_str().map(str::to_owned),
        revision: serde_json::from_value(record["updated_at"].clone()).unwrap(),
        kind,
    }
}

#[test]
fn ledger_change_feed_filters_committed_records_during_live_delivery_and_resume() {
    // AppState's debug startup needs more room than libtest's default stack.
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| actix_web::rt::System::new().block_on(Box::pin(ledger_change_feed_fixture())))
        .expect("start the Ledger Host fixture")
        .join()
        .expect("the Ledger Host fixture passes");
}

async fn ledger_change_feed_fixture() {
    use bamboo_agent_core::AgentEvent;
    use LedgerRecordChangeKind::{Cancelled, Created, Updated};

    let home = tempfile::tempdir().unwrap();
    let state = AppState::new(home.path().to_path_buf())
        .await
        .unwrap()
        .into_http_data();
    let (listener, port) = test_listener();
    let host = build_h1_server(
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
        None,
    )
    .unwrap();
    let host_handle = host.handle();
    let host_join = tokio::spawn(host);
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    let api = format!("http://127.0.0.1:{port}/api/v1");
    let marker = |name: &str| {
        state.account_sink.record(
            None,
            &AgentEvent::SessionDeleted {
                session_id: name.to_owned(),
            },
        );
    };
    marker("ledger-feed-initial");

    let subscribe = |query: &str| http.get(format!("{api}/stream{query}"));
    let project_a = "?ledger_scope=project&ledger_project_key=project-a";
    let project_b = "?ledger_scope=project&ledger_project_key=project-b";
    let global = "?ledger_scope=global";
    let (live_a, live_b, live_global, unscoped) = tokio::try_join!(
        subscribe(project_a).send(),
        subscribe(project_b).send(),
        subscribe(global).send(),
        subscribe("").send(),
    )
    .unwrap();
    let live_a = live_a.error_for_status().unwrap();
    let live_b = live_b.error_for_status().unwrap();
    let live_global = live_global.error_for_status().unwrap();
    let unscoped = unscoped.error_for_status().unwrap();

    let create = |body: Value| {
        let request = http.post(format!("{api}/ledger/records")).json(&body);
        async move {
            request
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        }
    };
    let created = create(json!({
        "title": "Book a room",
        "scope": "project",
        "project_key": "project-a",
    }))
    .await;
    let record_id = created["record"]["id"].as_str().unwrap();
    let record = format!("{api}/ledger/records/{record_id}?project_key=project-a");
    let updated = http
        .patch(&record)
        .json(&json!({"title": "Confirm the room"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let cancelled = http
        .delete(&record)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(cancelled["record"]["status"], "cancelled");

    let foreign =
        create(json!({"title": "Foreign project", "scope": "project", "project_key": "project-b"}))
            .await;
    let personal = create(json!({"title": "Personal record"})).await;
    let rejected = http
        .post(format!("{api}/ledger/records"))
        .json(&json!({"scope": "project", "project_key": "project-a"}))
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), reqwest::StatusCode::BAD_REQUEST);
    let missing_key = subscribe("?ledger_scope=project").send().await.unwrap();
    assert_eq!(missing_key.status(), reqwest::StatusCode::BAD_REQUEST);

    let completed = "ledger-feed-completed";
    marker(completed);
    let (changes_a, changes_b, changes_global, changes_unscoped) = tokio::join!(
        ledger_events_before_marker(live_a, completed),
        ledger_events_before_marker(live_b, completed),
        ledger_events_before_marker(live_global, completed),
        ledger_events_before_marker(unscoped, completed),
    );
    let expected_a = [
        ledger_change_from_http(&created, Created),
        ledger_change_from_http(&updated, Updated),
        ledger_change_from_http(&cancelled, Cancelled),
    ];
    assert_eq!(
        changes_a
            .iter()
            .map(|(_, change)| change)
            .collect::<Vec<_>>(),
        expected_a.iter().collect::<Vec<_>>()
    );
    assert_eq!(changes_b.len(), 1);
    assert_eq!(changes_b[0].1, ledger_change_from_http(&foreign, Created));
    assert_eq!(changes_global.len(), 1);
    assert_eq!(
        changes_global[0].1,
        ledger_change_from_http(&personal, Created)
    );
    assert!(changes_unscoped.is_empty());

    let resumed = subscribe(project_a)
        .header("Last-Event-ID", changes_a[0].0.to_string())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(
        ledger_events_before_marker(resumed, completed).await,
        changes_a[1..]
    );

    stop_server(host_handle, host_join).await;
}

#[actix_web::test]
async fn local_chat_starts_streams_and_accepts_followups_while_disk_is_locked() {
    use actix_web::HttpServer;
    use bamboo_domain::FinalReplyTurnStats;
    use bamboo_storage::local_chat::{self, Position, Store};
    use chrono::Utc;
    use std::sync::Mutex;
    use tokio_tungstenite::connect_async;

    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let release = Arc::new(Notify::new());
    let (provider_listener, upstream_port) = test_listener();
    let provider = {
        let captured = captured.clone();
        let release = release.clone();
        HttpServer::new(move || {
            App::new().app_data(web::Data::new((captured.clone(), release.clone()))).route(
                "/v1/chat/completions",
                web::post().to(|body: web::Json<Value>, fixture: web::Data<(Arc<Mutex<Vec<Value>>>, Arc<Notify>)>| async move {
                    let turn = {
                        let mut requests = fixture.get_ref().0.lock().unwrap();
                        requests.push(body.into_inner());
                        requests.len()
                    };
                    let release = fixture.get_ref().1.clone();
                    let frames = async_stream::stream! {
                        let reply = format!("reply-{turn}");
                        let finish = if turn == 1 { "length" } else { "stop" };
                        yield Ok::<_, std::io::Error>(web::Bytes::from(format!(
                            "data: {}\n\n", json!({"id":"fixture","model":"gpt-4.1-mini","choices":[{"index":0,"delta":{"content":reply},"finish_reason":finish}]})
                        )));
                        release.notified().await;
                        yield Ok(web::Bytes::from(format!(
                            "data: {}\n\n", json!({
                                "id":"fixture","model":"gpt-4.1-mini","choices":[],
                                "usage":{"prompt_tokens":turn * 7,"completion_tokens":turn * 3,"total_tokens":turn * 10}
                            })
                        )));
                        yield Ok(web::Bytes::from_static(b"data: [DONE]\n\n"));
                    };
                    HttpResponse::Ok().content_type("text/event-stream").streaming(frames)
                }),
            )
        }).workers(1).disable_signals().listen(provider_listener).unwrap().run()
    };
    let provider_handle = provider.handle();
    let provider_join = tokio::spawn(provider);
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.json"),
        json!({
            "provider":"openai",
            "default_provider_instance":"openai",
            "provider_instances":{"openai":{"provider_type":"openai","enabled":true,
                "api_key":"fixture","base_url":format!("http://127.0.0.1:{upstream_port}/v1"),
                "model":"gpt-4.1-mini","runtime_models":["gpt-4.1-mini"]}},
            "defaults":{"chat":{"provider":"openai","model":"gpt-4.1-mini"}},
            "model_limits":[{"model_pattern":"gpt-4.1-mini","max_context_tokens":16384,"max_output_tokens":512}],
            "features":{"provider_model_ref":true,"chat_ultra_by_default":false}
        })
        .to_string(),
    )
    .unwrap();
    let start_host = || async {
        let state = AppState::new(home.path().to_path_buf())
            .await
            .unwrap()
            .into_http_data();
        let (listener, port) = test_listener();
        let host = build_h1_server(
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
            None,
        )
        .unwrap();
        let handle = host.handle();
        (state, port, handle, tokio::spawn(host))
    };
    let (state, port, host_handle, host_join) = start_host().await;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let api = format!("http://127.0.0.1:{port}/api/v1");
    let chat = &format!("{api}/chat");
    let first_message_id = uuid::Uuid::new_v4();
    let id = local_chat::session_id(first_message_id);
    let store = Store::new(home.path());
    assert_eq!(
        store.claim_host().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    // Prevent the background task from appending either input or result.
    let disk_lock = store.open_writer(&id, Position::default()).unwrap();
    let log = home.path().join("local-chats").join(format!("{id}.jsonl"));
    let history = format!("{api}/sessions/{id}/history");
    let mut user_ids = Vec::new();
    let mut messages_before_save = Vec::new();
    for turn in 1..=3 {
        let cancelled = turn == 3;
        let message_id = if turn == 1 {
            first_message_id
        } else {
            uuid::Uuid::new_v4()
        }
        .to_string();
        let request = json!({
            "session_id":(turn > 1).then_some(&id), "message":format!("question-{turn}"),
            "reasoning_effort":(turn == 1).then_some("low"),
            "model_ref":{"provider":"openai","model":"gpt-4.1-mini","reasoning_effort":(turn == 2).then_some("high")}
        });
        if turn == 2 {
            let mut with_image = request.clone();
            with_image["images"] = json!([{"base64":"AQ==","type":"image/png"}]);
            let rejected = http
                .post(chat)
                .header("Bamboo-Chat-Mode", "local-jsonl")
                .header("Bamboo-Chat-Message-Id", &message_id)
                .json(&with_image)
                .send()
                .await
                .unwrap();
            assert_eq!(rejected.status(), reqwest::StatusCode::BAD_REQUEST);
            let body: Value = rejected.json().await.unwrap();
            assert_eq!(body["error"]["code"], "local_chat_unsupported_input");
            assert_eq!(captured.lock().unwrap().len(), 1);
        }
        let send = || {
            http.post(chat)
                .header("Bamboo-Chat-Mode", "local-jsonl")
                .header("Bamboo-Chat-Message-Id", &message_id)
                .json(&request)
                .send()
        };
        let ack: Value = send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ack["status"], "local_started");
        assert_eq!(ack["session_id"], id);
        user_ids.push(message_id.clone());
        assert_eq!(std::fs::metadata(&log).unwrap().len(), 0);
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
        let streamed = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(frame) = socket.next().await {
                let frame: Value = serde_json::from_str(frame.unwrap().to_text().unwrap()).unwrap();
                assert_ne!(frame["event"]["type"], "session_history_committed");
                if frame["event"]["content"] == format!("reply-{turn}") {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap();
        assert!(streamed);
        let retry: Value = send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(retry, ack);
        let pending_question: Value = http
            .get(format!("{api}/respond/{id}/pending"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(pending_question["has_pending_question"], false);
        let pending: Value = http
            .get(&history)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let pending = pending["messages"].as_array().unwrap();
        assert_eq!(pending.len(), turn * 2 - 1);
        let pending_user = pending.last().unwrap();
        assert_eq!(pending_user["id"], message_id);
        assert!(pending_user["metadata"]["turn_stats"].is_null());

        let finish_started_at = Utc::now();
        let expected_event = if cancelled {
            http.post(format!("{api}/sessions/{id}/stop"))
                .header("Bamboo-Run-Id", &message_id)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            "cancelled"
        } else {
            release.notify_one();
            "complete"
        };
        let terminal = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(frame) = socket.next().await {
                let frame: Value = serde_json::from_str(frame.unwrap().to_text().unwrap()).unwrap();
                assert_ne!(frame["event"]["type"], "session_history_committed");
                if frame["control"]["type"] == "terminal" {
                    return false;
                }
                if frame["event"]["type"] == expected_event {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap();
        assert!(terminal);
        let response = http
            .get(&history)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(matches!(
            response.headers()["bamboo-history-persistence"]
                .to_str()
                .unwrap(),
            "pending" | "retrying"
        ));
        let body: Value = response.json().await.unwrap();
        messages_before_save = body["messages"].as_array().unwrap().clone();
        if cancelled {
            assert_eq!(messages_before_save, *pending);
        } else {
            assert_eq!(messages_before_save.len(), turn * 2);
            let reply = messages_before_save.last().unwrap();
            assert_eq!(reply["content"], format!("reply-{turn}"));
            assert_eq!(reply["phase"], "final_answer");
            assert_ne!(reply["id"], message_id);
            assert!(reply["id"].as_str().is_some_and(|id| !id.is_empty()));
            let stats: FinalReplyTurnStats = serde_json::from_value(
                reply["metadata"][FinalReplyTurnStats::METADATA_KEY].clone(),
            )
            .expect("the accepted final reply has turn stats");
            assert_eq!(stats.total_tokens, turn as u64 * 10);
            assert!(stats.completed_at >= finish_started_at);
            assert!(stats.completed_at <= Utc::now());
        }
        assert_eq!(std::fs::metadata(&log).unwrap().len(), 0);
        assert!(state.session_store.get_index_entry(&id).await.is_none());
        assert!(!state.agent_runners.read().await.contains_key(&id));
        socket.close(None).await.unwrap();
    }
    let first_reply = &messages_before_save[1];
    let second_reply = &messages_before_save[3];
    assert_ne!(first_reply["id"], second_reply["id"]);
    assert_ne!(
        first_reply["metadata"]["turn_stats"]["completed_at"],
        second_reply["metadata"]["turn_stats"]["completed_at"],
    );
    assert_full_and_paged_local_chat_history(&http, &history, &messages_before_save).await;
    let sessions: Value = http
        .get(format!("{api}/sessions"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(sessions["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry["id"] == id && entry["message_count"] == 5));
    let last_run = state.local_chats.live(&id).unwrap();
    drop(disk_lock);
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let response = http
                .get(&history)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            if response.headers()["bamboo-history-persistence"] == "saved" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("background writes save the completed turns and cancellation after unlock");
    assert_full_and_paged_local_chat_history(&http, &history, &messages_before_save).await;
    let records: Vec<Value> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records.len(), user_ids.len() * 2);
    for (index, message_id) in user_ids.iter().enumerate() {
        let accepted = &records[index * 2];
        let finished = &records[index * 2 + 1];
        assert_eq!(accepted["seq"], index * 2 + 1);
        assert_eq!(accepted["input"]["user"]["id"], *message_id);
        assert_eq!(
            accepted["input"]["reasoning_effort"],
            if index == 0 { "low" } else { "high" }
        );
        assert_eq!(finished["seq"], index * 2 + 2);
        assert_eq!(finished["message_id"], *message_id);
        if let Some(reply) = messages_before_save.get(index * 2 + 1) {
            assert_eq!(finished["outcome"]["assistant"], *reply);
            assert_eq!(
                reply["metadata"].get("output_truncated"),
                (index == 0).then_some(&Value::Bool(true))
            );
            let stats = &reply["metadata"][FinalReplyTurnStats::METADATA_KEY];
            assert_eq!(finished["at"], stats["completed_at"]);
            assert_eq!(
                finished["outcome"]["usage"]["total_tokens"],
                stats["total_tokens"],
            );
        } else {
            assert_eq!(finished["outcome"], json!({"status":"cancelled"}));
        }
    }
    assert!(last_run.progress.borrow().committed);
    {
        let requests = captured.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(
            requests
                .iter()
                .all(|request| request["max_completion_tokens"] == 512
                    || request["max_tokens"] == 512)
        );
        assert!(requests[1]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["content"] == "reply-1"));
        assert!(requests.iter().all(|request| {
            request["tools"]
                .as_array()
                .is_some_and(|tools| tools.len() == 1 && tools[0]["function"]["name"] == "SubAgent")
        }));
    }
    stop_server(host_handle, host_join).await;
    state.shutdown().await;
    drop(state);
    tokio::time::timeout(Duration::from_secs(8), async {
        while store.claim_host().is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the first host releases the saved journal");
    let (state, port, host_handle, host_join) = start_host().await;
    let history = format!("http://127.0.0.1:{port}/api/v1/sessions/{id}/history");
    assert_full_and_paged_local_chat_history(&http, &history, &messages_before_save).await;
    stop_server(host_handle, host_join).await;
    state.shutdown().await;
    stop_server(provider_handle, provider_join).await;
}

async fn assert_full_and_paged_local_chat_history(
    http: &reqwest::Client,
    history: &str,
    expected_messages: &[Value],
) {
    let read = |request: reqwest::RequestBuilder| async move {
        request
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    };
    let full = read(http.get(history)).await;
    assert_eq!(full["messages"].as_array().unwrap(), expected_messages);
    let mut pages = expected_messages.rchunks(2).peekable();
    let mut before: Option<String> = None;
    while let Some(expected) = pages.next() {
        let request = http.get(history).query(&[("limit", "2")]);
        let request = match before {
            Some(ref cursor) => request.query(&[("before_message_id", cursor.as_str())]),
            None => request,
        };
        let page = read(request).await;
        assert_eq!(page["messages"].as_array().unwrap(), expected);
        before = page["next_before_message_id"].as_str().map(str::to_owned);
        assert_eq!(before.is_some(), pages.peek().is_some());
    }
}

async fn stop_server_gracefully(
    handle: actix_web::dev::ServerHandle,
    join: tokio::task::JoinHandle<std::io::Result<()>>,
) {
    if tokio::time::timeout(Duration::from_secs(3), handle.stop(true))
        .await
        .is_err()
    {
        join.abort();
        let _ = join.await;
        panic!("graceful stop waited for the worker shutdown timeout");
    }
    join.await
        .expect("server task joins")
        .expect("server exits cleanly");
}

async fn read_http_response_head<R>(stream: &mut R) -> Vec<u8>
where
    R: AsyncRead + Unpin,
{
    let mut response = Vec::new();
    let mut chunk = [0_u8; 1024];

    tokio::time::timeout(Duration::from_secs(3), async {
        while !response.windows(4).any(|window| window == b"\r\n\r\n") {
            let read = stream
                .read(&mut chunk)
                .await
                .expect("read HTTP response head");
            assert_ne!(read, 0, "connection closed before the response head");
            response.extend_from_slice(&chunk[..read]);
        }
    })
    .await
    .expect("HTTP response head arrives before timeout");

    response
}

#[derive(Default)]
struct DrainState {
    calls: AtomicUsize,
    completed: AtomicUsize,
    started: Notify,
    release: Notify,
}

async fn blocking_drain_handler(state: web::Data<DrainState>) -> HttpResponse {
    state.calls.fetch_add(1, Ordering::SeqCst);
    state.started.notify_one();
    state.release.notified().await;
    state.completed.fetch_add(1, Ordering::SeqCst);
    HttpResponse::Ok().body("completed-current-request")
}

async fn queued_drain_handler(state: web::Data<DrainState>) -> HttpResponse {
    state.calls.fetch_add(1, Ordering::SeqCst);
    HttpResponse::Ok().body("unexpected-queued-request")
}

#[actix_web::test]
async fn graceful_stop_closes_idle_keep_alive_connection_without_worker_timeout() {
    let (listener, port) = test_listener();
    let server = build_h1_server(
        || {
            App::new().route(
                "/idle",
                web::get().to(|| async { HttpResponse::Ok().finish() }),
            )
        },
        vec![listener],
        1,
        None,
        None,
    )
    .expect("build plaintext H1 server");
    let handle = server.handle();
    let join = tokio::spawn(server);

    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect idle keep-alive client");
    stream
        .write_all(b"GET /idle HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n")
        .await
        .expect("send idle keep-alive request");
    let response = read_http_response_head(&mut stream).await;
    assert!(
        response.starts_with(b"HTTP/1.1 200"),
        "unexpected HTTP response: {}",
        String::from_utf8_lossy(&response)
    );

    if tokio::time::timeout(Duration::from_secs(3), handle.stop(true))
        .await
        .is_err()
    {
        join.abort();
        let _ = join.await;
        panic!("graceful stop waited for the worker shutdown timeout");
    }

    let mut trailing = [0_u8; 1];
    let read = tokio::time::timeout(Duration::from_secs(1), stream.read(&mut trailing))
        .await
        .expect("graceful drain closes the idle connection")
        .expect("read idle connection EOF");
    assert_eq!(read, 0, "idle connection remained open after graceful stop");
    join.await
        .expect("server task joins")
        .expect("server exits cleanly");
}

#[actix_web::test]
async fn graceful_stop_finishes_current_request_without_starting_buffered_request() {
    let proactive = tokio_util::sync::CancellationToken::new();
    let state = Arc::new(DrainState::default());
    let state_for_factory = state.clone();
    let (listener, port) = test_listener();
    let server = build_h1_server(
        move || {
            App::new()
                .app_data(web::Data::from(state_for_factory.clone()))
                .route(
                    "/idle",
                    web::get().to(|| async { HttpResponse::Ok().finish() }),
                )
                .route("/current", web::get().to(blocking_drain_handler))
                .route("/queued", web::get().to(queued_drain_handler))
        },
        vec![listener],
        1,
        None,
        Some(proactive.clone()),
    )
    .expect("build plaintext H1 server");
    let handle = server.handle();
    let join = tokio::spawn(server);

    // Keep a second connection idle so its prompt EOF is an observable barrier
    // proving that the graceful-drain signal reached this worker's H1
    // dispatchers before the active request is released.
    let mut idle_stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect idle keep-alive client");
    idle_stream
        .write_all(b"GET /idle HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n")
        .await
        .expect("send idle keep-alive request");
    let idle_response = read_http_response_head(&mut idle_stream).await;
    assert!(
        idle_response.starts_with(b"HTTP/1.1 200"),
        "unexpected idle HTTP response: {}",
        String::from_utf8_lossy(&idle_response)
    );

    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect pipelined keep-alive client");
    // Complete one request on the connection that will carry active and queued
    // work. This is the connection-local lifecycle barrier used by Actix's own
    // graceful-drain regression: it proves that the dispatcher has completed a
    // full request/response cycle and entered keep-alive before shutdown races
    // with the next pipelined request.
    stream
        .write_all(b"GET /idle HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n")
        .await
        .expect("establish active keep-alive connection");
    let active_idle_response = read_http_response_head(&mut stream).await;
    assert!(
        active_idle_response.starts_with(b"HTTP/1.1 200"),
        "unexpected active-connection warmup response: {}",
        String::from_utf8_lossy(&active_idle_response)
    );

    stream
        .write_all(
            b"GET /current HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n\
              GET /queued HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n",
        )
        .await
        .expect("buffer two HTTP requests");
    tokio::time::timeout(Duration::from_secs(3), state.started.notified())
        .await
        .expect("current request starts before timeout");

    assert!(!proactive.is_cancelled());
    let mut graceful_stop = tokio::spawn(async move { handle.stop(true).await });

    let mut trailing = [0_u8; 1];
    let idle_connection_closed =
        tokio::time::timeout(Duration::from_secs(3), idle_stream.read(&mut trailing)).await;

    let revoked_before_release =
        tokio::time::timeout(Duration::from_secs(3), proactive.cancelled())
            .await
            .is_ok();
    state.release.notify_one();

    // Read concurrently with the server's stop future. This gives the in-flight
    // response room to drain before the connection is closed and lets an old,
    // unwired dispatcher expose an incorrectly started queued response.
    let active_response = tokio::time::timeout(Duration::from_secs(3), async {
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.map(|_| response)
    })
    .await;

    // Always release client-held sockets before awaiting shutdown completion so
    // a failing regression cannot strand Actix workers until their long default
    // shutdown timeout.
    drop((idle_stream, stream));

    let graceful_stop_result =
        tokio::time::timeout(Duration::from_secs(3), &mut graceful_stop).await;
    if graceful_stop_result.is_err() {
        graceful_stop.abort();
        let _ = graceful_stop.await;
    }

    let mut join = join;
    let server_join_result = tokio::time::timeout(Duration::from_secs(3), &mut join).await;
    if server_join_result.is_err() {
        join.abort();
        let _ = join.await;
    }

    assert!(
        revoked_before_release,
        "proactive grants stayed live during HTTP drain"
    );
    assert!(
        matches!(idle_connection_closed, Ok(Ok(0))),
        "idle keep-alive connection did not close after the drain signal: {idle_connection_closed:?}"
    );
    let response = active_response
        .expect("drained connection closes after current response")
        .expect("read drained HTTP response");
    assert_eq!(
        response
            .windows(b"HTTP/1.1 200".len())
            .filter(|window| *window == b"HTTP/1.1 200")
            .count(),
        1,
        "only the in-flight request may receive a response: {}",
        String::from_utf8_lossy(&response)
    );
    assert!(
        response
            .windows(b"completed-current-request".len())
            .any(|window| window == b"completed-current-request"),
        "the in-flight request must complete before the connection drains"
    );
    assert_eq!(
        state.completed.load(Ordering::SeqCst),
        1,
        "the in-flight handler must finish exactly once before its response drains"
    );
    assert_eq!(
        state.calls.load(Ordering::SeqCst),
        1,
        "the buffered request must not enter the application service"
    );
    assert!(
        matches!(graceful_stop_result, Ok(Ok(()))),
        "graceful stop did not complete cleanly: {graceful_stop_result:?}"
    );
    assert!(
        matches!(server_join_result, Ok(Ok(Ok(())))),
        "server did not exit cleanly: {server_join_result:?}"
    );
}

#[actix_web::test]
async fn plaintext_server_is_http11_and_reports_insecure_context() {
    async fn transport(req: HttpRequest) -> HttpResponse {
        HttpResponse::Ok().json(json!({
            "scheme": req.connection_info().scheme(),
            "host": req.app_config().host(),
            "address": req.app_config().local_addr(),
            "version": format!("{:?}", req.version()),
        }))
    }

    let (listener, port) = test_listener();
    let (other_listener, other_port) = test_listener();
    let server = build_h1_server(
        || App::new().route("/transport", web::get().to(transport)),
        vec![listener, other_listener],
        1,
        None,
        None,
    )
    .expect("build plaintext H1 server");
    let handle = server.handle();
    let join = tokio::spawn(server);

    for port in [port, other_port] {
        let address = format!("127.0.0.1:{port}");
        let response = reqwest::get(format!("http://{address}/transport"))
            .await
            .expect("plaintext request");
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        assert_eq!(response.version(), reqwest::Version::HTTP_11);
        let body: Value = response.json().await.expect("transport response JSON");
        assert_eq!(body["scheme"], "http");
        assert_eq!(body["host"], address);
        assert_eq!(body["address"], address);
        assert_eq!(body["version"], "HTTP/1.1");
    }

    stop_server(handle, join).await;
}

#[actix_web::test]
async fn renewed_pem_pair_reloads_on_the_same_listener_and_failed_reloads_keep_identity() {
    use rustls::pki_types::pem::PemObject;
    use tokio::io::AsyncBufReadExt;
    let old = tempfile::tempdir().unwrap();
    let renewed = tempfile::tempdir().unwrap();
    let (cert_file, key_file) = gen_self_signed(old.path())
        .expect("generate original throwaway pair")
        .expect("openssl is required for the renewal reproduction");
    let (new_cert, new_key) = gen_self_signed(renewed.path())
        .expect("generate renewed throwaway pair")
        .expect("openssl is required for the renewal reproduction");
    let leaf = |path: &std::path::Path| {
        rustls::pki_types::CertificateDer::from_pem_file(path)
            .unwrap()
            .to_vec()
    };
    let old_der = leaf(&cert_file);
    let renewed_der = leaf(&new_cert);
    assert_ne!(old_der, renewed_der);
    let config = TlsConfig {
        cert_file,
        key_file,
    };
    let (rustls, reload) = super::tls::build_with_reload(&config).unwrap();
    let (listener, port) = test_listener();
    let server = build_h1_server(
        || {
            App::new().route(
                "/renewal",
                web::get().to(|| async { HttpResponse::Ok().finish() }),
            )
        },
        vec![listener],
        1,
        Some(rustls),
        None,
    )
    .unwrap();
    let handle = server.handle();
    let join = tokio::spawn(server);
    async fn fresh_connection(port: u16) -> tokio_native_tls::TlsStream<TcpStream> {
        // New connector/context and TCP socket each time: no shared client
        // session cache, pooled connection or resumed handshake.
        let connector = TlsConnector::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .unwrap();
        let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            TokioTlsConnector::from(connector).connect("localhost", tcp),
        )
        .await
        .unwrap()
        .unwrap()
    }
    fn peer_leaf(tls: &tokio_native_tls::TlsStream<TcpStream>) -> Vec<u8> {
        tls.get_ref()
            .peer_certificate()
            .unwrap()
            .unwrap()
            .to_der()
            .unwrap()
    }
    let mut existing = fresh_connection(port).await;
    assert_eq!(peer_leaf(&existing), old_der);

    // A half-replaced pair must be rejected before publication. Confirm the
    // diagnostic and the certificate on a real new, non-resumed connection.
    std::fs::copy(&new_cert, &config.cert_file).unwrap();
    assert!(reload.refresh().is_err());
    assert!(reload.last_error().is_some());
    assert_eq!(peer_leaf(&fresh_connection(port).await), old_der);

    std::fs::copy(&new_key, &config.key_file).unwrap();
    // Do not invoke refresh for the valid replacement: prove the production
    // watcher activates it automatically, without rebuilding the server.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if peer_leaf(&fresh_connection(port).await) == renewed_der {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("renewed identity becomes visible to new full handshakes");
    assert!(reload.last_error().is_none());

    std::fs::write(&config.key_file, b"invalid private PEM").unwrap();
    assert!(reload.refresh().is_err());
    assert!(reload.last_error().is_some());
    assert_eq!(peer_leaf(&fresh_connection(port).await), renewed_der);

    // The pre-renewal TLS connection survives both publication and rejection.
    existing
        .write_all(b"GET /renewal HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    existing.flush().await.unwrap();
    let mut status = String::new();
    tokio::time::timeout(
        Duration::from_secs(5),
        tokio::io::BufReader::new(&mut existing).read_line(&mut status),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(status.starts_with("HTTP/1.1 200"), "{status}");
    assert_eq!(peer_leaf(&existing), old_der);
    drop(existing);
    drop(reload);
    stop_server(handle, join).await;
}

#[actix_web::test]
async fn password_cookie_transport_uses_native_tls_not_forwarded_scheme_labels() {
    let fixture = tempfile::tempdir().unwrap();
    let (cert_file, key_file) = gen_self_signed(fixture.path())
        .unwrap()
        .expect("openssl is required for the native transport reproduction");
    let tls = build_rustls_config(&TlsConfig {
        cert_file,
        key_file,
    })
    .unwrap();
    for native_tls in [false, true] {
        let data = tempfile::tempdir().unwrap();
        let state = web::Data::new(AppState::new(data.path().to_owned()).await.unwrap());
        state.config.write().await.access_control = Some(bamboo_config::AccessControlConfig {
            password_enabled: true,
            password_hash: Some(
                "a65192f8d645bc4d19765b8ea61bfbb896dc999cb88a4be419518c5493f92c9d".into(),
            ),
            password_salt: Some("01010101010101010101010101010101".into()),
            ..Default::default()
        });
        let app_state = state.clone();
        let (listener, port) = test_listener();
        let server = build_h1_server(
            move || {
                App::new()
                    .app_data(app_state.clone())
                    .configure(configure_routes)
            },
            vec![listener],
            1,
            native_tls.then(|| tls.clone()),
            None,
        )
        .unwrap();
        let handle = server.handle();
        let join = tokio::spawn(server);
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .unwrap();
        let url = format!(
            "{}://127.0.0.1:{port}/api/v1/bamboo/access/verify",
            if native_tls { "https" } else { "http" }
        );
        for (header_name, header_value) in [
            ("", ""),
            ("forwarded", "proto=http"),
            ("x-forwarded-proto", "http"),
            ("forwarded", "proto=https"),
            ("x-forwarded-proto", "https"),
        ] {
            let mut request = client
                .post(&url)
                .header("host", "localhost")
                .json(&json!({"password":"secret"}));
            if !header_name.is_empty() {
                request = request.header(header_name, header_value);
            }
            let response = request.send().await.unwrap();
            let status = response.status();
            let cookie = cookie::Cookie::parse(
                response
                    .headers()
                    .get("set-cookie")
                    .unwrap()
                    .to_str()
                    .unwrap(),
            )
            .unwrap();
            eprintln!("1800 native_tls={native_tls} header={header_name}:{header_value} status={status} secure={} http_only={:?} same_site={:?} max_age={:?}",
                cookie.secure().unwrap_or(false), cookie.http_only(), cookie.same_site(), cookie.max_age());
            assert_eq!(status, reqwest::StatusCode::OK);
            assert_eq!(cookie.secure().unwrap_or(false), native_tls);
            assert_eq!(cookie.http_only(), Some(true));
            assert_eq!(cookie.same_site(), Some(cookie::SameSite::Lax));
            assert_eq!(cookie.max_age(), Some(cookie::time::Duration::hours(12)));
        }
        // A non-local Host on plaintext is not desktop local bypass. This is
        // an otherwise real request over the isolated loopback test listener.
        if !native_tls {
            let remote = client
                .post(&url)
                .header("host", "bamboo.example.com")
                .header("x-forwarded-proto", "https")
                .json(&json!({"password":"secret"}))
                .send()
                .await
                .unwrap();
            eprintln!("1800 native plaintext/non-local Host with spoofed https: status={} cookie_issued={}",
                remote.status(), remote.headers().contains_key("set-cookie"));
            assert_eq!(remote.status(), reqwest::StatusCode::FORBIDDEN);
            assert!(!remote.headers().contains_key("set-cookie"));
        } else {
            let remote = client
                .post(&url)
                .header("host", "bamboo.example.com")
                .header("forwarded", "proto=http")
                .json(&json!({"password":"secret"}))
                .send()
                .await
                .unwrap();
            assert_eq!(remote.status(), reqwest::StatusCode::OK);
            let cookie = cookie::Cookie::parse(
                remote
                    .headers()
                    .get("set-cookie")
                    .unwrap()
                    .to_str()
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(cookie.secure(), Some(true));
        }
        stop_server(handle, join).await;
        state.shutdown().await;
    }
}

#[actix_web::test]
async fn rustls_server_is_http11_secure_wss_and_never_negotiates_h2() {
    async fn transport(req: HttpRequest) -> HttpResponse {
        HttpResponse::Ok().json(json!({
            "scheme": req.connection_info().scheme(),
            "version": format!("{:?}", req.version()),
        }))
    }

    let fixture = tempfile::tempdir().expect("TLS fixture tempdir");
    let Some((cert_file, key_file)) =
        gen_self_signed(fixture.path()).expect("present openssl should generate the TLS fixture")
    else {
        eprintln!("skipping live TLS transport test: openssl unavailable");
        return;
    };
    let tls = TlsConfig {
        cert_file,
        key_file,
    };
    let rustls = build_rustls_config(&tls).expect("valid Rustls config");

    let mut unsafe_alpn = rustls.clone();
    unsafe_alpn.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let (unsafe_listener, _) = test_listener();
    let unsafe_error =
        match build_h1_server(App::new, vec![unsafe_listener], 1, Some(unsafe_alpn), None) {
            Ok(_) => panic!("an H1 dispatcher must reject a config that advertises h2"),
            Err(error) => error,
        };
    assert_eq!(unsafe_error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(unsafe_error.to_string().contains("only ALPN http/1.1"));

    let state_dir = tempfile::tempdir().expect("AppState tempdir");
    let state = web::Data::new(
        AppState::new(state_dir.path().to_path_buf())
            .await
            .expect("test AppState"),
    );
    let state_for_factory = state.clone();
    let (listener, port) = test_listener();
    let server = build_h1_server(
        move || {
            App::new()
                .app_data(state_for_factory.clone())
                .route("/__transport", web::get().to(transport))
                .configure(configure_routes)
        },
        vec![listener],
        1,
        Some(rustls),
        None,
    )
    .expect("build Rustls H1 server");
    let handle = server.handle();
    let join = tokio::spawn(server);

    // A normal HTTPS client that offers H2 and H1 must be pinned to H1, and
    // Actix must still mark the request context secure for URL/cookie logic.
    let https = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .expect("HTTPS test client");
    let response = https
        .get(format!("https://127.0.0.1:{port}/__transport"))
        .send()
        .await
        .expect("HTTPS request");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(response.version(), reqwest::Version::HTTP_11);
    let body: Value = response.json().await.expect("transport response JSON");
    assert_eq!(body["scheme"], "https");
    assert_eq!(body["version"], "HTTP/1.1");

    // Even an H2-only client can never select H2. TLS stacks may either reject
    // the no-overlap handshake or complete it with no ALPN; both are safe.
    let h2_only = TlsConnector::builder()
        .danger_accept_invalid_certs(true)
        .request_alpns(&["h2"])
        .build()
        .expect("H2-only TLS connector");
    let tcp = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("TCP connection for H2-only ALPN");
    if let Ok(stream) = TokioTlsConnector::from(h2_only)
        .connect("localhost", tcp)
        .await
    {
        assert_ne!(
            stream
                .get_ref()
                .negotiated_alpn()
                .expect("query negotiated ALPN")
                .as_deref(),
            Some(b"h2".as_slice()),
            "the H1-only listener must never negotiate h2"
        );
    }

    // Exercise the real `/v2/stream` WSS upgrade, application ping/pong, and
    // negotiated ALPN through the replacement Tungstenite client.
    let native = TlsConnector::builder()
        .danger_accept_invalid_certs(true)
        .request_alpns(&["h2", "http/1.1"])
        .build()
        .expect("WSS TLS connector");
    let request = format!("wss://127.0.0.1:{port}/v2/stream")
        .into_client_request()
        .expect("WSS request");
    let (mut websocket, upgrade) =
        connect_async_tls_with_config(request, None, false, Some(Connector::NativeTls(native)))
            .await
            .expect("real WSS /v2/stream upgrade");
    assert_eq!(upgrade.status().as_u16(), 101);
    match websocket.get_ref() {
        MaybeTlsStream::NativeTls(stream) => assert_eq!(
            stream
                .get_ref()
                .negotiated_alpn()
                .expect("query WSS ALPN")
                .as_deref(),
            Some(b"http/1.1".as_slice())
        ),
        stream => panic!("expected native TLS WSS stream, got {stream:?}"),
    }

    websocket
        .send(Message::Text(r#"{"type":"ping"}"#.into()))
        .await
        .expect("send WSS application ping");
    let pong = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match websocket.next().await.expect("WSS remains open") {
                Ok(Message::Text(text)) => {
                    let value: Value = serde_json::from_str(text.as_str()).expect("JSON WSS frame");
                    if value["type"] == "pong" {
                        break value;
                    }
                }
                Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => continue,
                Ok(Message::Close(frame)) => panic!("WSS closed before pong: {frame:?}"),
                Ok(other) => panic!("unexpected WSS frame before pong: {other:?}"),
                Err(error) => panic!("WSS read failed before pong: {error}"),
            }
        }
    })
    .await
    .expect("application pong arrives before timeout");
    assert_eq!(pong["type"], "pong");

    websocket.close(None).await.expect("close WSS client");

    // Keep a real TLS/H1 connection idle while the server drains. This covers
    // the Rustls listener factory independently from the plaintext drain
    // tests above; without the propagated signal, stop(true) waits for the
    // ordinary keep-alive or worker shutdown timeout.
    let idle_tls = TlsConnector::builder()
        .danger_accept_invalid_certs(true)
        .request_alpns(&["http/1.1"])
        .build()
        .expect("idle H1 TLS connector");
    let tcp = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("TCP connection for idle H1 TLS client");
    let mut idle_tls = TokioTlsConnector::from(idle_tls)
        .connect("localhost", tcp)
        .await
        .expect("idle H1 TLS handshake");
    idle_tls
        .write_all(
            b"GET /__transport HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n",
        )
        .await
        .expect("send idle H1 TLS request");
    let response = read_http_response_head(&mut idle_tls).await;
    assert!(
        response.starts_with(b"HTTP/1.1 200"),
        "unexpected idle TLS response: {}",
        String::from_utf8_lossy(&response)
    );

    stop_server_gracefully(handle, join).await;
}
