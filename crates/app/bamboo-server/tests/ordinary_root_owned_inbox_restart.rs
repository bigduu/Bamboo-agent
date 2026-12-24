//! Actual AppState/HTTP runtimes, stopped before checkpoint or during a provider call.
//! The provider lives outside both Hosts; no Actor lease is manufactured here.
use actix_web::{web, App, HttpResponse, HttpServer};
use bamboo_domain::{
    ActorActivation, ActorDirectoryEntry, Role, Session, SessionInboxPort, SessionMessageId,
    Storage,
};
use bamboo_server::{configure_routes, AppState};
use bamboo_storage::{FileSessionInbox, SessionStoreV2};
use chrono::Utc;
use serde_json::{json, Value};
use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

const ROOT: &str = "owned-root-restart";
const ID: &str = "owned-input-restart-once";
const INPUT: &str = "OWNED_RESTART_INPUT: return one plain answer without tools";
const REPLY: &str = "OWNED_RESTART_COMPLETED";
const WAIT: Duration = Duration::from_secs(45);

fn publish_fixture_ready(ready: &Path, bytes: &[u8], before_write: impl FnOnce()) {
    // The unique ready name is readable only after its complete JSON is staged.
    let staging = ready.with_extension("json.pending");
    let mut file = std::fs::File::create(&staging).unwrap();
    before_write();
    file.write_all(bytes).unwrap();
    drop(file);
    std::fs::rename(staging, ready).unwrap();
}

#[test]
fn fixture_ready_is_not_readable_until_complete_json_is_published() {
    let temp = tempfile::tempdir().unwrap();
    let ready = temp.path().join("fixture-ready.json");
    let bytes = serde_json::to_vec(&json!({"base":"http://127.0.0.1:12345/api/v1"})).unwrap();
    let (created_tx, created_rx) = std::sync::mpsc::sync_channel(0);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(0);
    let writer_ready = ready.clone();
    let writer_bytes = bytes.clone();
    let writer = std::thread::spawn(move || {
        publish_fixture_ready(&writer_ready, &writer_bytes, || {
            created_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
    });
    created_rx.recv().unwrap();
    // Hold the exact create-before-write window, without scheduling sleeps.
    let unpublished = std::fs::read(&ready);
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    assert!(
        matches!(unpublished, Err(error) if error.kind() == std::io::ErrorKind::NotFound),
        "the final ready path must remain absent while the staging file is empty"
    );
    let published = std::fs::read(&ready).unwrap();
    assert_eq!(published, bytes);
    let value: Value = serde_json::from_slice(&published).unwrap();
    assert_eq!(value["base"], "http://127.0.0.1:12345/api/v1");
    assert!(!ready.with_extension("json.pending").exists());
}

struct Probe {
    home: PathBuf,
    workspace: PathBuf,
    calls: AtomicUsize,
    partial_sent: Option<tokio::sync::Notify>,
}

async fn provider(body: web::Json<Value>, probe: web::Data<Probe>) -> HttpResponse {
    if body["model"] == "owned-root" {
        assert_eq!(
            probe.calls.fetch_add(1, Ordering::SeqCst),
            0,
            "duplicate Root request"
        );
        let count = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| {
                message["role"] == "user"
                    && message["content"]
                        .as_str()
                        .is_some_and(|text| text.contains(INPUT))
            })
            .count();
        assert_eq!(count, 1, "one provider-visible typed input after recovery");
        let store = Arc::new(SessionStoreV2::new(probe.home.clone()).await.unwrap());
        let canonical = store.load_session(ROOT).await.unwrap().unwrap();
        let workspace = canonical.workspace_path_meta().unwrap();
        assert_eq!(
            Path::new(&workspace).canonicalize().unwrap(),
            probe.workspace.canonicalize().unwrap(),
            "the actual provider must see the prepared canonical Workspace"
        );
        let has_tool = |name: &str| {
            body["tools"]
                .as_array()
                .is_some_and(|tools| tools.iter().any(|tool| tool["function"]["name"] == name))
        };
        assert!(
            has_tool("skills_list") && has_tool("skills_read"),
            "recovery must retain the registered finite Source surface"
        );
        assert_eq!(
            canonical
                .messages
                .iter()
                .filter(|message| message.id == ID)
                .count(),
            1
        );
        assert!(canonical
            .session_inbox_admission()
            .unwrap()
            .contains(&SessionMessageId::parse(ID).unwrap()));
        let inbox = FileSessionInbox::new(store, Default::default());
        assert!(
            inbox
                .was_admitted(ROOT, &SessionMessageId::parse(ID).unwrap())
                .await
                .unwrap(),
            "actual owned ACK must precede provider execution"
        );
        if probe.partial_sent.is_some() {
            let chunk = json!({
                "id":"unfinished", "object":"chat.completion.chunk",
                "choices":[{"index":0,"delta":{"tool_calls":[{
                    "index":0,"id":"partial-read","type":"function",
                    "function":{"name":"Read","arguments":"{\"file_path\":"}
                }]},"finish_reason":null}]
            });
            return HttpResponse::Ok()
                .content_type("text/event-stream")
                .streaming(async_stream::stream! {
                    yield Ok::<_, std::io::Error>(web::Bytes::from(format!("data: {chunk}\n\n")));
                    // Actix has taken the fragment. Never supply a closing
                    // argument, finish reason, usage report or DONE frame.
                    probe.partial_sent.as_ref().unwrap().notify_one();
                    std::future::pending::<()>().await;
                });
        }
    }
    let answer = if body["model"] == "owned-root" {
        REPLY
    } else {
        "auxiliary"
    };
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .body(format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"id":"restart-fixture","object":"chat.completion.chunk",
            "choices":[{"index":0,"delta":{"content":answer},"finish_reason":"stop"}]})
        ))
}

struct Host {
    child: Option<std::process::Child>,
    base: String,
    cut: PathBuf,
    log: PathBuf,
}

impl Host {
    async fn start(home: &Path, pause: bool) -> Self {
        let id = uuid::Uuid::new_v4();
        let ready = home.join(format!("fixture-ready-{id}.json"));
        let cut = home.join(format!("fixture-claimed-{id}.json"));
        let log_path = home.join(format!("fixture-host-{id}.log"));
        let log = std::fs::File::create(&log_path).unwrap();
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "host_fixture_subprocess_entry",
                "--nocapture",
            ])
            .env("BAMBOO_OWNED_RESTART_FIXTURE_HOME", home)
            .env("BAMBOO_OWNED_RESTART_FIXTURE_READY", &ready)
            .env("BAMBOO_OWNED_RESTART_FIXTURE_CUT", &cut)
            .env(
                "BAMBOO_OWNED_RESTART_FIXTURE_PAUSE",
                if pause { "1" } else { "0" },
            )
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::from(log.try_clone().unwrap()))
            .stderr(std::process::Stdio::from(log))
            .spawn()
            .unwrap();
        let mut host = Self {
            child: Some(child),
            base: String::new(),
            cut,
            log: log_path,
        };
        host.base = tokio::time::timeout(WAIT, async {
            loop {
                assert!(
                    host.child.as_mut().unwrap().try_wait().unwrap().is_none(),
                    "fixture Host exited"
                );
                if let Ok(bytes) = std::fs::read(&ready) {
                    let value: Value = serde_json::from_slice(&bytes).unwrap();
                    break value["base"].as_str().unwrap().to_owned();
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        host
    }

    async fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().unwrap();
            let status = tokio::task::spawn_blocking(move || child.wait().unwrap())
                .await
                .unwrap();
            assert!(
                !status.success(),
                "this fixture removes the whole owned Host process"
            );
        }
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[actix_web::test]
async fn first_chat_exact_receipt_survives_host_process_loss() {
    use wiremock::{matchers, Mock, MockServer, ResponseTemplate};

    let home = tempfile::tempdir().unwrap();
    let provider = MockServer::start().await;
    let chunk = json!({"id":"first-chat","choices":[{"index":0,"delta":{"content":"first input saved"},"finish_reason":"stop"}]});
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {chunk}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        ))
        .mount(&provider)
        .await;
    let config = json!({
        "provider":"openai",
        "providers":{"openai":{"api_key":"fixture","base_url":format!("{}/v1", provider.uri()),
            "model":"chat-model","fast_model":"auxiliary-model"}},
        "defaults":{"chat":{"provider":"openai","model":"chat-model"},
            "fast":{"provider":"openai","model":"auxiliary-model"}}
    });
    std::fs::write(
        home.path().join("config.json"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    let payloads = [
        (
            "first-chat-native",
            json!({"message":"plain first input","model":"chat-model"}),
        ),
        (
            "first-chat-references",
            json!({"message":"first input with references","model":"chat-model","thread_id":"first-chat-thread"}),
        ),
        (
            "first-chat-explicit",
            json!({"message":"first input with caller ID","model":"chat-model","message_id":"first-chat-caller-input"}),
        ),
    ];
    let post = |base: &str, key: &str, payload: &Value| {
        client
            .post(format!("{base}/chat"))
            .header("Idempotency-Key", key)
            .json(payload)
            .send()
    };
    let mut first = Host::start(home.path(), false).await;
    let initial_index_size = SessionStoreV2::new(home.path().into())
        .await
        .unwrap()
        .list_index_entries()
        .await
        .len();
    let mut receipts = Vec::new();
    for (key, payload) in &payloads {
        let response = post(&first.base, key, payload).await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED, "{key}");
        let receipt = response.json::<Value>().await.unwrap();
        assert_eq!(receipt["status"], "started", "{key}: {receipt}");
        assert!(receipt["run_id"].is_string());
        assert!(receipt["message_id"].as_str().is_some());
        assert_eq!(receipt["ingress_seq"], 1);
        receipts.push(receipt);
    }
    assert_eq!(receipts[2]["message_id"], "first-chat-caller-input");
    // Let the first Host return each reply before process loss. Replaying the
    // input on the new Host must only recover its durable receipt.
    for receipt in &receipts {
        let session = receipt["session_id"].as_str().unwrap();
        tokio::time::timeout(WAIT, async {
            loop {
                let history: Value = client
                    .get(format!("{}/sessions/{session}/history", first.base))
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if history["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m["role"] == "assistant" && m["content"] == "first input saved")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("first Host persisted the reply");
    }
    let delayed_key = "first-chat-late-original";
    let delayed = json!({"message":"recovery wins before this request","model":"chat-model"});
    let negative = client
        .post(format!("{}/chat/recover", first.base))
        .header("Idempotency-Key", delayed_key)
        .json(&delayed)
        .send()
        .await
        .unwrap();
    assert_eq!(negative.status(), reqwest::StatusCode::OK);
    assert_eq!(
        negative.json::<Value>().await.unwrap()["status"],
        "not_admitted"
    );
    first.stop().await;

    let mut restarted = Host::start(home.path(), false).await;
    let storage = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
    let inbox = FileSessionInbox::new(storage.clone(), Default::default());
    let index_size = storage.list_index_entries().await.len();
    assert_eq!(index_size, initial_index_size + payloads.len());
    let late = post(&restarted.base, delayed_key, &delayed).await.unwrap();
    assert_eq!(late.status(), reqwest::StatusCode::CONFLICT);
    assert_eq!(
        late.json::<Value>().await.unwrap()["error"]["code"],
        "first_chat_not_admitted"
    );
    for ((key, payload), receipt) in payloads.iter().zip(receipts) {
        let (a, b) = tokio::try_join!(
            post(&restarted.base, key, payload),
            post(&restarted.base, key, payload),
        )
        .unwrap();
        let id = receipt["session_id"].as_str().unwrap();
        for replay in [a, b] {
            assert_eq!(replay.status(), reqwest::StatusCode::OK, "{key}");
            let recovered = replay.json::<Value>().await.unwrap();
            assert_eq!(recovered["status"], "accepted");
            assert!(recovered.get("run_id").is_none());
            for field in ["session_id", "message_id", "ingress_seq", "stream_url"] {
                assert_eq!(recovered[field], receipt[field], "{key} {field}");
            }
        }
        let session = storage.load_session(id).await.unwrap().unwrap();
        let input = receipt["message_id"].as_str().unwrap();
        assert_eq!(session.messages.iter().filter(|m| m.id == input).count(), 1);
        assert!(inbox
            .was_admitted(id, &SessionMessageId::parse(input).unwrap())
            .await
            .unwrap());
        assert_eq!(inbox.inspect(id).await.unwrap().pending, 0);
    }
    restarted.stop().await;
    let reopened = SessionStoreV2::new(home.path().into()).await.unwrap();
    assert_eq!(reopened.list_index_entries().await.len(), index_size);
    let primary_calls = provider
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| {
            request
                .body_json::<Value>()
                .is_ok_and(|body| body["model"] == "chat-model")
        })
        .count();
    assert_eq!(
        primary_calls,
        payloads.len(),
        "one model turn per accepted input across restart"
    );
}

fn recovery_diagnostics(home: &Path, host: &mut Host, provider_calls: usize) -> String {
    let directory = home.join("sessions").join(ROOT);
    let mut state = serde_json::Map::new();
    state.insert("now".into(), json!(Utc::now()));
    state.insert("provider_calls".into(), json!(provider_calls));
    state.insert(
        "host_exit".into(),
        json!(host
            .child
            .as_mut()
            .map(|child| format!("{:?}", child.try_wait()))),
    );
    for name in ["session.json", "actor-authority.json"] {
        let value = if name == "session.json" {
            bamboo_storage::v2::read_session_main_snapshot(&directory.join(name))
        } else {
            std::fs::read(directory.join(name))
        }
        .map_err(|error| error.to_string())
        .and_then(|bytes| {
            serde_json::from_slice::<Value>(&bytes).map_err(|error| error.to_string())
        });
        state.insert(name.into(), match value {
                Ok(value) if name == "session.json" => {
                    let canonical = serde_json::from_value::<Session>(value.clone()).ok();
                    json!({
                "last_run_status":canonical.as_ref().and_then(Session::last_run_status),
                "last_run_error":canonical.as_ref().and_then(Session::last_run_error),
                "metadata":value["metadata"],
                "version":value["version"],
                "messages":value["messages"].as_array().map(|messages| messages.iter().map(|message| json!({
                    "id":message["id"], "role":message["role"],
                    "content":message["content"].as_str().map(|text| text.chars().take(512).collect::<String>())
                })).collect::<Vec<_>>())
            })
                }
            Ok(value) => value,
            Err(error) => json!({"read_error":error}),
        });
    }
    for name in ["inbox/cur", "inbox/new", "inbox/admitted"] {
        let files = std::fs::read_dir(directory.join(name)).map(|entries| {
            entries
                .filter_map(Result::ok)
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
        });
        state.insert(
            name.into(),
            match files {
                Ok(files) => json!(files),
                Err(error) => json!({"read_error":error.to_string()}),
            },
        );
    }
    let log = std::fs::read_to_string(&host.log).unwrap_or_else(|error| error.to_string());
    let log_tail = log
        .chars()
        .rev()
        .take(16384)
        .collect::<String>()
        .chars()
        .rev()
        .collect::<String>();
    format!(
        "synthetic recovery state: {}\nHost log tail:\n{log_tail}",
        Value::Object(state)
    )
}

// This is a test executable's entrypoint, never a production environment hook.
#[actix_web::test]
#[ignore = "invoked only by the parent fixture in its isolated data root"]
async fn host_fixture_subprocess_entry() {
    let Some(home) = std::env::var_os("BAMBOO_OWNED_RESTART_FIXTURE_HOME") else {
        return;
    };
    let _ = tracing_subscriber::fmt()
        .with_env_filter("bamboo_server=info,bamboo_engine=info,bamboo_storage=info")
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .try_init();
    let home = PathBuf::from(home);
    let ready = PathBuf::from(std::env::var_os("BAMBOO_OWNED_RESTART_FIXTURE_READY").unwrap());
    let cut = PathBuf::from(std::env::var_os("BAMBOO_OWNED_RESTART_FIXTURE_CUT").unwrap());
    let state = web::Data::new(
        AppState::new_with_memory_store(
            home.clone(),
            bamboo_memory::memory_store::MemoryStore::new(home.join("jiandu")),
        )
        .await
        .unwrap(),
    );
    if std::env::var("BAMBOO_OWNED_RESTART_FIXTURE_PAUSE").as_deref() == Ok("1") {
        let (mut reached, mut release) = state
            .session_store
            .pause_full_save_before_filesystem_commit_for_test(ROOT);
        let held = state.clone();
        let directory = home.join("sessions").join(ROOT);
        actix_web::rt::spawn(async move {
            for _ in 0..6 {
                tokio::time::timeout(WAIT, reached.wait()).await.unwrap();
                // An earlier full save can precede the first owned claim that
                // creates this queue. The crash cut still requires a claim.
                let has_claim = match std::fs::read_dir(directory.join("inbox/cur")) {
                    Ok(mut entries) => entries.next().transpose().unwrap().is_some(),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                    Err(error) => panic!("failed to read the Inbox claim queue: {error}"),
                };
                if has_claim {
                    std::fs::write(&cut, b"{\"claimed\":true}").unwrap();
                    // Keep the actual named checkpoint held until process loss.
                    std::future::pending::<()>().await;
                }
                let next = held
                    .session_store
                    .pause_full_save_before_filesystem_commit_for_test(ROOT);
                tokio::time::timeout(WAIT, release.wait()).await.unwrap();
                (reached, release) = next;
            }
            panic!("owned checkpoint cut did not appear within six full saves");
        });
    }
    let factory = state.clone();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(factory.clone())
            .configure(configure_routes)
    })
    .workers(1)
    .bind(("127.0.0.1", 0))
    .unwrap();
    let base = format!("http://{}/api/v1", server.addrs()[0]);
    let running = server.run();
    publish_fixture_ready(
        &ready,
        &serde_json::to_vec(&json!({"base":base})).unwrap(),
        || {},
    );
    running.await.unwrap();
}

async fn deliver(client: &reqwest::Client, host: &Host) {
    let response = client
        .post(format!("{}/sessions/{ROOT}/guidance", host.base))
        .json(&json!({"id":ID,"text":INPUT,"mode":"after_round"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        reqwest::StatusCode::ACCEPTED,
        "guidance: {}",
        response.text().await.unwrap()
    );
}

#[actix_web::test]
async fn claimed_owned_input_survives_real_host_process_loss_and_restarts_once() {
    assert_owned_input_restart(Restart::Claimed).await;
}

#[actix_web::test]
async fn claimed_owned_restart_preserves_canonical_workspace_over_stale_legacy_path() {
    assert_owned_input_restart(Restart::ClaimedCanonical).await;
}

#[actix_web::test]
async fn cold_reads_do_not_replay_an_unfinished_provider_request_after_host_loss() {
    assert_owned_input_restart(Restart::DuringProvider).await;
}

enum Restart {
    Claimed,
    ClaimedCanonical,
    DuringProvider,
}

async fn assert_owned_input_restart(cut: Restart) {
    let canonical_workspace = matches!(cut, Restart::ClaimedCanonical);
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("data");
    std::fs::create_dir_all(&home).unwrap();
    let workspace = home.join("workspaces").join(if canonical_workspace {
        "canonical-existing"
    } else {
        ROOT
    });
    let probe = web::Data::new(Probe {
        home: home.clone(),
        workspace: workspace.clone(),
        calls: AtomicUsize::new(0),
        partial_sent: matches!(cut, Restart::DuringProvider).then(tokio::sync::Notify::new),
    });
    let factory_probe = probe.clone();
    let provider_server = HttpServer::new(move || {
        App::new()
            .app_data(factory_probe.clone())
            .route("/v1/chat/completions", web::post().to(provider))
            .route(
                "/v1/models",
                web::get().to(|| async {
                    HttpResponse::Ok()
                        .json(json!({"data":[{"id":"owned-root"},{"id":"owned-auxiliary"}]}))
                }),
            )
    })
    .workers(1)
    .bind(("127.0.0.1", 0))
    .unwrap();
    let provider_url = format!("http://{}/v1", provider_server.addrs()[0]);
    let provider_server = provider_server.run();
    let provider_handle = provider_server.handle();
    actix_web::rt::spawn(provider_server);
    std::fs::write(
        home.join("config.json"),
        serde_json::to_vec(&json!({
            "provider":"openai", "features":{"provider_model_ref":true},
            "providers":{"openai":{"api_key":"fixture","base_url":provider_url,
                "model":"owned-root","fast_model":"owned-auxiliary"}},
            "defaults":{"chat":{"provider":"openai","model":"owned-root"},
                "fast":{"provider":"openai","model":"owned-auxiliary"}},
            "subagents":{"runtime":"actor","executor":"bamboo_runtime"}
        }))
        .unwrap(),
    )
    .unwrap();
    let original = SessionStoreV2::new(home.clone()).await.unwrap();
    let mut root = Session::new(ROOT, "owned-root");
    if canonical_workspace {
        std::fs::create_dir_all(&workspace).unwrap();
        root.set_workspace_path_meta(workspace.to_string_lossy().into_owned());
        let stale = home.join("workspaces/stale-legacy");
        std::fs::create_dir_all(&stale).unwrap();
        root.workspace = Some(stale.to_string_lossy().into_owned());
    } else {
        assert!(root.workspace_path_meta().is_none());
        assert!(root.workspace.is_none());
    }
    root.add_message(bamboo_domain::Message::user("original Root transcript"));
    original.save_session(&root).await.unwrap();
    drop(original);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    if let Some(partial) = &probe.partial_sent {
        assert_provider_restart(&client, &probe, partial).await;
        provider_handle.stop(false).await;
        return;
    }
    let mut a = Host::start(&home, true).await;
    // A cold guidance request can await activation. Keep that actual HTTP
    // request in flight while observing the deliberately held checkpoint.
    let sending_client = client.clone();
    let sending_base = a.base.clone();
    let sending = tokio::spawn(async move {
        sending_client
            .post(format!("{sending_base}/sessions/{ROOT}/guidance"))
            .json(&json!({"id":ID,"text":INPUT,"mode":"after_round"}))
            .send()
            .await
    });
    let reached_cut = tokio::time::timeout(WAIT, async {
        while !a.cut.exists() {
            assert!(a.child.as_mut().unwrap().try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        reached_cut.is_ok(),
        "Host A did not reach its owned Inbox cut\n{}",
        recovery_diagnostics(&home, &mut a, probe.calls.load(Ordering::SeqCst)),
    );
    let directory = home.join("sessions").join(ROOT);
    let cur: Vec<_> = std::fs::read_dir(directory.join("inbox/cur"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(
        cur.len(),
        1,
        "the real consumer has claimed one owned input"
    );
    let transport: Value = serde_json::from_slice(&std::fs::read(&cur[0]).unwrap()).unwrap();
    assert_eq!(transport["kind"], "session_envelope_owned_v3");
    let lease = &transport["session_inbox_lease"]["token"];
    assert!(lease["epoch"].as_u64().unwrap() > 0);
    let input_expiry: chrono::DateTime<Utc> =
        serde_json::from_value(lease["expires_at"].clone()).unwrap();
    let a_owner = owner(&home);
    let a_activation = a_owner.activation.unwrap();
    assert!(input_expiry <= a_activation.lease_expires_at);
    eprintln!(
        "synthetic restart claim: now={} input_expiry={} root_expiry={} attempt={}",
        Utc::now(),
        input_expiry,
        a_activation.lease_expires_at,
        a_activation.attempt
    );
    let main: Session = serde_json::from_slice(
        &bamboo_storage::v2::read_session_main_snapshot(&directory.join("session.json")).unwrap(),
    )
    .unwrap();
    assert!(!main.messages.iter().any(|message| message.id == ID));
    assert_eq!(probe.calls.load(Ordering::SeqCst), 0);
    a.stop().await;
    // The caller may lose the response during Host shutdown. The physical
    // owned transport above, rather than this HTTP receipt, proves delivery.
    let _ = tokio::time::timeout(WAIT, sending).await.unwrap().unwrap();
    assert!(
        cur[0].exists(),
        "Host shutdown preserves the uncheckpointed typed transport"
    );
    let mut b = Host::start(&home, false).await;
    // B can only recover the stopped Host's Root once that Root's real
    // activation lease has lapsed. Derive the window from the lease A actually
    // claimed so a lease-length change widens the proof instead of truncating
    // it, without weakening the "actual expiry" assertion below.
    let recovery_window = (a_activation.lease_expires_at - Utc::now())
        .to_std()
        .unwrap_or_default()
        + WAIT;
    tokio::time::timeout(recovery_window, async {
        loop {
            let store = SessionStoreV2::new(home.clone()).await.unwrap();
            let session = store.load_session(ROOT).await.unwrap().unwrap();
            if session
                .messages
                .iter()
                .any(|message| message.content == REPLY)
                && session.last_run_status().as_deref() == Some("completed")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap_or_else(|error| {
        panic!(
            "B recovers after actual Root and Inbox lease expiry: {error:?}\n{}",
            recovery_diagnostics(&home, &mut b, probe.calls.load(Ordering::SeqCst))
        )
    });
    let canonical = SessionStoreV2::new(home.clone())
        .await
        .unwrap()
        .load_session(ROOT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        Path::new(&canonical.workspace_path_meta().unwrap())
            .canonicalize()
            .unwrap(),
        workspace.canonicalize().unwrap(),
        "the completed checkpoint must preserve the same canonical Workspace"
    );
    assert_eq!(
        canonical
            .messages
            .iter()
            .filter(|message| message.id == ID)
            .count(),
        1
    );
    assert!(
        Utc::now() >= input_expiry,
        "recovery uses actual Inbox expiry"
    );
    let b_owner = owner(&home);
    assert!(b_owner.activation.unwrap().attempt > a_activation.attempt);
    let admitted: Vec<_> = std::fs::read_dir(directory.join("inbox/admitted"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(admitted.len(), 1);
    let receipt: Value = serde_json::from_slice(&std::fs::read(&admitted[0]).unwrap()).unwrap();
    assert!(
        receipt["session_inbox_lease"]["token"]["epoch"]
            .as_u64()
            .unwrap()
            > lease["epoch"].as_u64().unwrap()
    );
    deliver(&client, &b).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        SessionStoreV2::new(home.clone())
            .await
            .unwrap()
            .load_session(ROOT)
            .await
            .unwrap()
            .unwrap()
            .messages
            .iter()
            .filter(|message| message.id == ID)
            .count(),
        1
    );
    b.stop().await;
    provider_handle.stop(false).await;
}

fn owner(home: &Path) -> ActorDirectoryEntry {
    let directory = home.join("sessions").join(ROOT);
    serde_json::from_slice(&std::fs::read(directory.join("actor-authority.json")).unwrap()).unwrap()
}

async fn read_json(client: &reqwest::Client, host: &Host, route: &str) -> Value {
    client
        .get(format!("{}/{route}", host.base))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn assert_unfinished(probe: &Probe) -> ActorActivation {
    assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
    let activation = owner(&probe.home).activation.unwrap();
    assert!(activation.finished_at.is_none());
    let store = Arc::new(SessionStoreV2::new(probe.home.clone()).await.unwrap());
    let session = store.load_session(ROOT).await.unwrap().unwrap();
    assert_eq!(session.messages.iter().filter(|m| m.id == ID).count(), 1);
    assert!(session
        .messages
        .iter()
        .all(|m| matches!(m.role, Role::User | Role::System)
            && m.tool_calls.as_ref().is_none_or(Vec::is_empty)
            && m.tool_call_id.is_none()));
    let runtime = session
        .agent_runtime_state
        .as_ref()
        .expect("checkpointed run");
    assert!(!runtime.run_id.is_empty());
    assert_eq!(runtime.round.total_tool_calls, 0);
    assert_eq!(runtime.tools.active_tool_calls, 0);
    assert_ne!(session.last_run_status().as_deref(), Some("completed"));
    let inbox = FileSessionInbox::new(store.clone(), Default::default());
    let backlog = inbox.inspect(ROOT).await.unwrap();
    assert_eq!((backlog.pending, backlog.claimed), (0, 0));
    assert!(inbox
        .was_admitted(ROOT, &SessionMessageId::parse(ID).unwrap())
        .await
        .unwrap());
    // A lone Root has no Child completion or parent-question outbox to wake it.
    assert!(store
        .list_child_run_statuses(ROOT)
        .await
        .unwrap()
        .is_empty());
    // The engine can use the session ID for a fresh run while the Host
    // records its activation separately. Check both receipt scopes.
    for run in [&runtime.run_id, &activation.run_id] {
        let usage = store
            .load_root_run_model_usage(ROOT, session.created_at, run)
            .await
            .unwrap();
        assert_eq!(
            usage.total.calls, 0,
            "no terminal call was observed for {run}"
        );
        assert_eq!(
            usage.total.confirmed_calls, 0,
            "no measured usage, including zero"
        );
    }
    eprintln!(
        "unfinished run={} engine={} attempt={} requests=1 pending=0 claimed=0 messages={} confirmed_calls=0",
        activation.run_id, runtime.run_id, activation.attempt, session.messages.len()
    );
    activation
}

async fn assert_provider_restart(
    client: &reqwest::Client,
    probe: &Probe,
    partial: &tokio::sync::Notify,
) {
    let home = &probe.home;
    let mut a = Host::start(home, false).await;
    deliver(client, &a).await;
    tokio::time::timeout(WAIT, partial.notified())
        .await
        .expect("provider emitted a fragment");
    let live = assert_unfinished(probe).await;
    assert!(live.lease_expires_at > Utc::now());
    a.stop().await;

    // A could have renewed between the snapshot and process loss.
    let stopped = assert_unfinished(probe).await;
    assert_eq!(stopped.activation_id, live.activation_id);
    assert_eq!(stopped.run_id, live.run_id);
    while let Ok(remaining) = (stopped.lease_expires_at - Utc::now()).to_std() {
        tokio::time::sleep(remaining).await;
    }

    let mut b = Host::start(home, false).await;
    for _ in 0..2 {
        let listing = read_json(client, &b, "sessions").await;
        assert!(listing["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["id"] == ROOT));
        let history = read_json(client, &b, &format!("sessions/{ROOT}/history")).await;
        let messages = history["messages"].as_array().unwrap();
        assert_eq!(messages.iter().filter(|m| m["id"] == ID).count(), 1);
        assert!(!messages
            .iter()
            .any(|m| m["role"] == "tool" || m["role"] == "assistant"));
        let reopened = assert_unfinished(probe).await;
        assert_eq!(reopened.activation_id, stopped.activation_id);
        assert_eq!(reopened.attempt, stopped.attempt);
        assert_eq!(reopened.run_id, stopped.run_id);
    }
    b.stop().await;
    assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
}
