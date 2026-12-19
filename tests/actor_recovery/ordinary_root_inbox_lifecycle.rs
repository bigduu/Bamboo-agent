//! Ordinary local Root input lifecycle through the real Host and Child processes.
//! Only the OpenAI-compatible provider is controlled; canonical V2 storage is read-only evidence.

#[path = "../support/ordinary_root_host.rs"]
mod host_startup;
#[path = "../support/responses_prefix_flow.rs"]
mod responses_prefix_flow;
#[path = "../support/session_coordination_flow.rs"]
mod session_coordination_flow;

use actix_web::{web, App, HttpResponse, HttpServer};
use bamboo_agent_core::storage::Storage;
use bamboo_domain::{Role, Session, SessionInboxPort, SessionMessageEnvelope, SessionMessageId};
use bamboo_storage::{FileSessionInbox, SessionStoreV2};
use host_startup::{observe_http, start_host, Host, HttpEvidence};
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

const ROOT_ID: &str = "ordinary-inbox-root";
const INPUT_ID: &str = "ordinary-durable-user-input";
const INPUT: &str =
    "ROOT_NEW_DURABLE_INPUT: acknowledge this input while the Child is still working.";
const INPUT_REPLY: &str = "ROOT_HANDLED_DURABLE_INPUT";
const CHILD_RESULT: &str = "ORIGINAL_CHILD_RESULT";
const COLLECTED: &str = "ROOT_COLLECTED_ORIGINAL_CHILD_RESULT";
const STALE_REPLY: &str = "CANCELLED_OWNER_MUST_NOT_COMMIT";
const SUCCESSOR_ID: &str = "ordinary-successor-input";
const SUCCESSOR: &str = "ROOT_SUCCESSOR_INPUT: replace the cancelled execution.";
const SUCCESSOR_REPLY: &str = "ROOT_SUCCESSOR_COMMITTED";
const WRITE_CALL: &str = "root-write-after-permission-tightening";
const RETRY_WRITE_CALL: &str = "root-write-with-current-permission";
const RESTART_WAIT: &str = "ROOT_RESTART_WAIT: hold this provider boundary without delegating.";
const ORPHAN_FAILURE: &str = "activation lease expired without a confirmed Host completion";
const HANDLED_ORPHAN: &str = "ROOT_HANDLED_ORPHANED_CHILD";

#[derive(Clone, Copy, Debug)]
enum Case {
    Input,
    Cancel,
    Permission,
    PendingRestart,
    OrphanedChild,
}

struct Probe {
    case: Case,
    workspace: PathBuf,
    delegated: AtomicBool,
    child_calls: AtomicUsize,
    input_calls: AtomicUsize,
    child_ready: AtomicBool,
    root_ready: AtomicBool,
    late_response_emitted: AtomicBool,
    requests: Mutex<Vec<Value>>,
    release_child: tokio::sync::watch::Sender<bool>,
    release_root: tokio::sync::watch::Sender<bool>,
}

/// The held provider boundary is released explicitly by the test, so this is
/// only a safety net. It must outlast a full Root/Child lease lapse (60s) plus
/// the bounded recovery that follows, otherwise the fixture aborts the held
/// response while the test is still waiting out the real lease.
const HOLD_BUDGET: Duration = Duration::from_secs(180);

async fn released(sender: &tokio::sync::watch::Sender<bool>) {
    let mut receiver = sender.subscribe();
    tokio::time::timeout(HOLD_BUDGET, async {
        while !*receiver.borrow_and_update() {
            receiver.changed().await.unwrap();
        }
    })
    .await
    .expect("fixture releases the held provider boundary");
}

fn has_user(body: &Value, marker: &str) -> bool {
    body["messages"].as_array().unwrap().iter().any(|message| {
        message["role"] == "user"
            && message["content"]
                .as_str()
                .is_some_and(|text| text.contains(marker))
    })
}

fn diagnostic_prefix(text: &str, cap: usize) -> &str {
    let mut end = text.len().min(cap);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn tool_call(id: &str, name: &str, args: Value) -> (Value, &'static str) {
    (
        json!({"tool_calls":[{"index":0,"id":id,"type":"function",
            "function":{"name":name,"arguments":args.to_string()}}]}),
        "tool_calls",
    )
}

async fn provider(body: web::Json<Value>, probe: web::Data<Probe>) -> HttpResponse {
    let body = body.into_inner();
    let tools: Vec<_> = body["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .take(32)
        .collect();
    let diagnostic = json!({
        "model":body["model"],"tools":tools,
        "has_input":has_user(&body,INPUT),"has_successor":has_user(&body,SUCCESSOR),
        "matched_previous_root_classifier":body["model"] == "inbox-root" && tools.contains(&"SubAgent")
    });
    {
        let mut requests = probe.requests.lock().unwrap();
        if requests.len() < 24 {
            eprintln!("ordinary fixture provider request: {diagnostic}");
            requests.push(diagnostic);
        }
    }
    let (delta, finish) = if body["model"] == "inbox-child" {
        assert_eq!(
            probe.child_calls.fetch_add(1, Ordering::SeqCst),
            0,
            "one actual Child provider admission for the original assignment"
        );
        assert!(has_user(&body, CHILD_RESULT));
        probe.child_ready.store(true, Ordering::SeqCst);
        released(&probe.release_child).await;
        (json!({"content":child_report().to_string()}), "stop")
    } else if body["model"] == "inbox-root" {
        // Foreground identity is the configured model. The runtime may project
        // the tool catalog after cancellation; that does not turn a Root
        // request into a background title or summary request.
        if matches!(probe.case, Case::PendingRestart) && !has_user(&body, INPUT) {
            probe.root_ready.store(true, Ordering::SeqCst);
            released(&probe.release_root).await;
            probe.late_response_emitted.store(true, Ordering::SeqCst);
            (json!({"content":STALE_REPLY}), "stop")
        } else if matches!(probe.case, Case::PendingRestart) {
            probe.input_calls.fetch_add(1, Ordering::SeqCst);
            (json!({"content":INPUT_REPLY}), "stop")
        } else if !probe.delegated.swap(true, Ordering::SeqCst) {
            tool_call(
                "root-original-child",
                "SubAgent",
                json!({"role":"worker","message":format!("Return this exact v1 child report; use no tools: {}", child_report())}),
            )
        } else if matches!(probe.case, Case::OrphanedChild) && has_user(&body, ORPHAN_FAILURE) {
            probe.input_calls.fetch_add(1, Ordering::SeqCst);
            (json!({"content":HANDLED_ORPHAN}), "stop")
        } else if has_user(&body, SUCCESSOR) {
            (json!({"content":SUCCESSOR_REPLY}), "stop")
        } else if body["messages"].as_array().unwrap().iter().any(|message| {
            message["role"] == "user"
                && message["content"]
                    .as_str()
                    .and_then(child_projection)
                    .is_some_and(|projection| {
                        projection["view"] == "typed_result"
                            && projection["available"] == true
                            && projection["child_report"] == child_report()
                    })
        }) {
            (json!({"content":COLLECTED}), "stop")
        } else if has_user(&body, INPUT) {
            let call = probe.input_calls.fetch_add(1, Ordering::SeqCst);
            probe.root_ready.store(true, Ordering::SeqCst);
            match probe.case {
                Case::Input => (json!({"content":INPUT_REPLY}), "stop"),
                Case::Cancel if call == 0 => {
                    released(&probe.release_root).await;
                    probe.late_response_emitted.store(true, Ordering::SeqCst);
                    (json!({"content":STALE_REPLY}), "stop")
                }
                Case::Permission if call <= 1 => {
                    if call == 0 {
                        released(&probe.release_root).await;
                    }
                    tool_call(
                        if call == 0 {
                            WRITE_CALL
                        } else {
                            RETRY_WRITE_CALL
                        },
                        "Write",
                        json!({"file_path":probe.workspace.join("permission-boundary.txt"),"content":"must require approval"}),
                    )
                }
                _ => (json!({"content":INPUT_REPLY}), "stop"),
            }
        } else {
            (json!({"content":"ROOT_WAITING_FOR_ORIGINAL_CHILD"}), "stop")
        }
    } else {
        (json!({"content":"auxiliary"}), "stop")
    };
    let event = json!({"id":"ordinary-inbox-fixture","object":"chat.completion.chunk",
        "choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .body(format!("data: {event}\n\ndata: [DONE]\n\n"))
}

fn child_report() -> Value {
    json!({"version":1,"outcome":"completed","summary":CHILD_RESULT,
        "reported_evidence":[],"reported_verification":[],"proposals":[],"blockers":[],"open_decisions":[]})
}

fn child_projection(content: &str) -> Option<Value> {
    // Only the Host's projection marker distinguishes delivery from assignment.
    let (_, projection) = content.split_once("Child typed result:\n")?;
    serde_json::from_str(projection.lines().next()?).ok()
}

struct Fixture {
    _temp: tempfile::TempDir,
    data: PathBuf,
    base: String,
    client: reqwest::Client,
    host: Option<Host>,
    probe: web::Data<Probe>,
    provider_handle: actix_web::dev::ServerHandle,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.probe.release_child.send_replace(true);
        self.probe.release_root.send_replace(true);
        drop(self.host.take());
    }
}

fn fixture_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        // Canonical/provider waits can outlive the Host's idle keep-alive.
        // Each control request gets a fresh connection, with no transport retry.
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap()
}

async fn post_control(
    client: &reqwest::Client,
    endpoint: &str,
    body: &Value,
) -> Result<(), HttpEvidence> {
    let response = client.post(endpoint).json(body).send().await;
    let mut evidence = HttpEvidence::default();
    if observe_http(response, &mut evidence).await {
        Ok(())
    } else {
        Err(evidence)
    }
}

mod fixture_transport_regression {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::sync::mpsc;

    fn listener() -> TcpListener {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    }

    fn accept(listener: &TcpListener) -> std::io::Result<TcpStream> {
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        loop {
            match listener.accept() {
                Ok((peer, _)) => {
                    // Darwin inherits O_NONBLOCK from the listener.
                    peer.set_nonblocking(false)?;
                    return Ok(peer);
                }
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn request(peer: &mut TcpStream, line: &str) -> std::io::Result<()> {
        peer.set_read_timeout(Some(Duration::from_secs(3)))?;
        let mut head = Vec::new();
        let mut byte = [0];
        while !head.ends_with(b"\r\n\r\n") {
            peer.read_exact(&mut byte)?;
            head.push(byte[0]);
            assert!(head.len() < 8192, "bounded request head");
        }
        assert!(head.starts_with(line.as_bytes()), "unexpected request line");
        Ok(())
    }

    fn reply(peer: &mut TcpStream, body: &str) -> std::io::Result<()> {
        peer.set_write_timeout(Some(Duration::from_secs(3)))?;
        write!(
            peer,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
            body.len()
        )?;
        peer.flush()
    }

    #[actix_web::test]
    async fn control_post_uses_new_connection_after_idle_peer_close() {
        let listener = listener();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let server_calls = calls.clone();
        let (close, close_requested) = mpsc::channel();
        let (closed, idle_closed) = mpsc::channel();
        let server = std::thread::spawn(move || -> std::io::Result<()> {
            let mut first = accept(&listener)?;
            request(&mut first, "GET /api/v1/health HTTP/1.1\r\n")?;
            reply(&mut first, r#"{"ready":true}"#)?;
            close_requested
                .recv_timeout(Duration::from_secs(3))
                .unwrap();
            let _ = first.shutdown(Shutdown::Both);
            closed.send(()).unwrap();
            // The Host remains alive; only its idle connection has closed.
            let mut second = accept(&listener)?;
            request(
                &mut second,
                &format!("POST /api/v1/stop/{ROOT_ID} HTTP/1.1\r\n"),
            )?;
            server_calls.fetch_add(1, Ordering::SeqCst);
            reply(&mut second, r#"{"success":true}"#)
        });
        let client = fixture_http_client();
        let first = client
            .get(format!("{base}/api/v1/health"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(first, r#"{"ready":true}"#);
        close.send(()).unwrap();
        // Block this current-thread reactor until the old peer is closed,
        // deterministically exposing an idle pooled connection's stale EOF.
        idle_closed.recv_timeout(Duration::from_secs(3)).unwrap();
        let response = client
            .post(format!("{base}/api/v1/stop/{ROOT_ID}"))
            .send()
            .await;
        let response = match response {
            Ok(response) => response.text().await,
            Err(error) => Err(error),
        };
        let served = server.join().unwrap();
        assert!(
            response.is_ok(),
            "control POST after idle close: {response:?}"
        );
        assert_eq!(response.unwrap(), r#"{"success":true}"#);
        served.expect("live Host accepted the new control connection");
        assert_eq!(calls.load(Ordering::SeqCst), 1, "one control POST");
    }

    #[actix_web::test]
    async fn control_transport_failure_is_returned_without_post_retry() {
        let listener = listener();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let server_calls = calls.clone();
        let client_done = done.clone();
        let server = std::thread::spawn(move || -> std::io::Result<()> {
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            loop {
                match listener.accept() {
                    Ok((mut peer, _)) => {
                        peer.set_nonblocking(false)?;
                        request(
                            &mut peer,
                            &format!("POST /api/v1/stop/{ROOT_ID} HTTP/1.1\r\n"),
                        )?;
                        server_calls.fetch_add(1, Ordering::SeqCst);
                        // A failure on the fresh request must remain a failure.
                        let _ = peer.shutdown(Shutdown::Both);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if client_done.load(Ordering::SeqCst) {
                            return Ok(());
                        }
                        if std::time::Instant::now() >= deadline {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                "bounded control-error observation",
                            ));
                        }
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) => return Err(error),
                }
            }
        });
        let response = post_control(
            &fixture_http_client(),
            &format!("{base}/api/v1/stop/{ROOT_ID}"),
            &json!({}),
        )
        .await;
        done.store(true, Ordering::SeqCst);
        let served = server.join().unwrap();
        let error = response.unwrap_err().to_string();
        assert!(error.starts_with("transport_error="), "{error}");
        served.expect("control-error fixture exits cleanly");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "failed POST is not replayed"
        );
    }

    #[actix_web::test]
    async fn control_refusals_report_empty_and_bounded_http_evidence_without_retry() {
        let calls = web::Data::new(AtomicUsize::new(0));
        let server_calls = calls.clone();
        let server = HttpServer::new(move || {
            App::new()
                .app_data(server_calls.clone())
                .route(
                    "/api/v1/chat",
                    web::post().to(|calls: web::Data<AtomicUsize>| async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        HttpResponse::Forbidden()
                            .insert_header(("x-request-id", "fixture-refusal"))
                            .insert_header(("set-cookie", "private=fixture-value"))
                            .finish()
                    }),
                )
                .route(
                    "/api/v1/refused",
                    web::post().to(|calls: web::Data<AtomicUsize>| async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        HttpResponse::ServiceUnavailable()
                            .insert_header((
                                "x-request-id",
                                format!("{}header-tail", "x".repeat(4096)),
                            ))
                            .body(format!("body-prefix{}body-tail", "y".repeat(4096)))
                    }),
                )
                .route(
                    "/api/v1/redirect",
                    web::post().to(|calls: web::Data<AtomicUsize>| async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        HttpResponse::TemporaryRedirect()
                            .insert_header(("location", "/api/v1/refused"))
                            .finish()
                    }),
                )
        })
        .workers(1)
        .bind(("127.0.0.1", 0))
        .unwrap();
        let base = format!("http://{}/api/v1", server.addrs()[0]);
        let server = server.run();
        let handle = server.handle();
        actix_web::rt::spawn(server);
        let client = fixture_http_client();

        let chat = post_control(&client, &format!("{base}/chat"), &json!({}))
            .await
            .unwrap_err()
            .to_string();
        assert!(chat.contains("status=403"), "{chat}");
        assert!(chat.contains("x-request-id=\"fixture-refusal\""), "{chat}");
        assert!(chat.contains("body=\"\" body_read=complete"), "{chat}");
        assert!(!chat.contains("fixture-value"), "{chat}");
        assert_eq!(calls.load(Ordering::SeqCst), 1, "one chat POST");

        let execute = post_control(&client, &format!("{base}/refused"), &json!({}))
            .await
            .unwrap_err()
            .to_string();
        assert!(execute.contains("status=503"), "{execute}");
        assert!(execute.contains("(truncated)"), "{execute}");
        assert!(execute.contains("body=\"body-prefix"), "{execute}");
        assert!(execute.contains("body_read=truncated at"), "{execute}");
        assert!(
            !execute.contains("header-tail") && !execute.contains("body-tail"),
            "{execute}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2, "one unavailable POST");

        let redirect = post_control(&client, &format!("{base}/redirect"), &json!({}))
            .await
            .unwrap_err()
            .to_string();
        assert!(redirect.contains("status=307"), "{redirect}");
        assert_eq!(calls.load(Ordering::SeqCst), 3, "one redirecting POST");
        handle.stop(false).await;
    }
}

impl Fixture {
    async fn new(case: Case) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let data = root.join("host");
        let workspace = root.join("workspace");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::create_dir_all(&workspace).unwrap();
        let projects = bamboo_projects::ProjectStore::open(&data).unwrap();
        let project = projects
            .create_with_project_path(
                "ordinary-root-input",
                None,
                workspace.to_string_lossy(),
                vec![],
            )
            .unwrap();
        let agents = projects.paths().project_home(&project.id).join("agents");
        std::fs::create_dir_all(&agents).unwrap();
        std::fs::write(agents.join("worker.md"), "---\nschema_version: 1\nname: worker\ndescription: One held typed report\nmodel_hint: openai:inbox-child\ntools:\n  deny: [Bash, Read, Glob, Edit, Write]\n---\nReturn the assigned v1 child report exactly; use no tools.\n").unwrap();
        let (release_child, _) = tokio::sync::watch::channel(false);
        let (release_root, _) = tokio::sync::watch::channel(false);
        let probe = web::Data::new(Probe {
            case,
            workspace: workspace.clone(),
            delegated: AtomicBool::new(false),
            child_calls: AtomicUsize::new(0),
            input_calls: AtomicUsize::new(0),
            child_ready: AtomicBool::new(false),
            root_ready: AtomicBool::new(false),
            late_response_emitted: AtomicBool::new(false),
            requests: Mutex::new(Vec::new()),
            release_child,
            release_root,
        });
        let provider_probe = probe.clone();
        let server = HttpServer::new(move || {
            App::new()
                .app_data(provider_probe.clone())
                .route("/v1/chat/completions", web::post().to(provider))
                .route(
                    "/v1/models",
                    web::get().to(|| async {
                        HttpResponse::Ok()
                            .json(json!({"data":[{"id":"inbox-root"},{"id":"inbox-child"},{"id":"inbox-auxiliary"}]}))
                    }),
                )
        })
        .workers(1)
        .bind(("127.0.0.1", 0))
        .unwrap();
        let provider_url = format!("http://{}/v1", server.addrs()[0]);
        let running = server.run();
        let provider_handle = running.handle();
        actix_web::rt::spawn(running);
        std::fs::write(data.join("config.json"), serde_json::to_vec(&json!({
            "provider":"openai","features":{"provider_model_ref":true},
            "providers":{"openai":{"api_key":"fixture","base_url":provider_url,"model":"inbox-root","fast_model":"inbox-auxiliary","runtime_models":["inbox-root","inbox-child","inbox-auxiliary"]}},
            "defaults":{"chat":{"provider":"openai","model":"inbox-root"},"fast":{"provider":"openai","model":"inbox-auxiliary"}},
            "subagents":{"runtime":"actor","executor":"bamboo_runtime","max_concurrent":1}
        })).unwrap()).unwrap();
        if matches!(case, Case::Permission) {
            // The first-run document prompts only at High risk; Write is
            // Medium. Explicitly select a threshold at which Default asks,
            // while the initial session Bypass still permits the operation.
            let mut permissions = bamboo_tools::permission::default_permission_document();
            permissions.confirm_threshold = Some(bamboo_tools::permission::RiskLevel::Medium);
            std::fs::write(
                data.join("permissions.json"),
                serde_json::to_vec(&json!({"schema_version":1,"revision":1,"data":permissions}))
                    .unwrap(),
            )
            .unwrap();
        }
        let client = fixture_http_client();
        let mut fixture = Self {
            _temp: temp,
            data: data.clone(),
            base: String::new(),
            client,
            host: Some(start_host(&data, 1)),
            probe,
            provider_handle,
        };
        fixture.healthy().await;
        fixture.initial_control("/chat", &json!({
            "session_id":ROOT_ID,"message":if matches!(case, Case::PendingRestart) {RESTART_WAIT} else {"Delegate one original Child and wait for its result."},
            "model":"inbox-root","provider":"openai","model_ref":{"provider":"openai","model":"inbox-root"},
            "thinking_mode":"standard","permission_mode":"bypass","workspace_path":workspace,"project_id":project.id
        })).await;
        fixture
    }

    async fn initial_control(&self, path: &str, body: &Value) {
        let endpoint = format!("{}{path}", self.base);
        if let Err(evidence) = post_control(&self.client, &endpoint, body).await {
            // Host teardown reports this launch's process state and log tail.
            panic!("POST {endpoint}: {evidence}");
        }
    }

    async fn healthy(&mut self) {
        let host = self.host.as_mut().unwrap();
        self.base = host.ready(&self.client).await.unwrap_or_else(|error| {
            let stage = if host.generation() == 1 {
                "initial"
            } else {
                "recovery"
            };
            panic!(
                "scenario=inbox case={:?} stage={stage}: {error}",
                self.probe.case
            )
        });
    }

    async fn canonical(&self) -> Session {
        SessionStoreV2::new(self.data.clone())
            .await
            .unwrap()
            .load_session(ROOT_ID)
            .await
            .unwrap()
            .unwrap()
    }

    /// Recovery can only proceed once the stopped Host's real Root lease lapses.
    /// Derive the budget from the lease that Host actually claimed so a
    /// lease-length change widens the wait instead of truncating the proof.
    fn recovery_budget(&self) -> Duration {
        let authority = self
            .data
            .join("sessions")
            .join(ROOT_ID)
            .join("actor-authority.json");
        let remaining = std::fs::read(&authority)
            .ok()
            .and_then(|bytes| {
                serde_json::from_slice::<bamboo_domain::ActorDirectoryEntry>(&bytes).ok()
            })
            .and_then(|entry| entry.activation)
            .and_then(|activation| {
                (activation.lease_expires_at - chrono::Utc::now())
                    .to_std()
                    .ok()
            })
            .unwrap_or_default();
        remaining + Duration::from_secs(30)
    }

    async fn wait(&mut self, reason: &str, predicate: impl Fn(&Session) -> bool) -> Session {
        self.wait_with_budget(self.recovery_budget(), reason, predicate)
            .await
    }

    async fn wait_with_budget(
        &mut self,
        budget: Duration,
        reason: &str,
        predicate: impl Fn(&Session) -> bool,
    ) -> Session {
        let result = tokio::time::timeout(budget, async {
            loop {
                assert!(
                    self.host.as_mut().unwrap().0.try_wait().unwrap().is_none(),
                    "Host exited at {reason}"
                );
                let session = self.canonical().await;
                assert_ne!(
                    session.last_run_status().as_deref(),
                    Some("error"),
                    "{reason}: {:?}",
                    session.last_run_error()
                );
                if predicate(&session) {
                    break session;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        match result {
            Ok(session) => session,
            Err(_) => {
                let session = self.canonical().await;
                let store = Arc::new(SessionStoreV2::new(self.data.clone()).await.unwrap());
                let inbox = FileSessionInbox::new(store, Default::default());
                let backlog = match inbox.inspect(ROOT_ID).await {
                    Ok(backlog) => {
                        json!({"pending":backlog.pending,"claimed":backlog.claimed,"generation":backlog.generation})
                    }
                    Err(error) => json!({"inspection_error":error.to_string()}),
                };
                let runtime = session.agent_runtime_state.as_ref().map(|runtime| {
                    json!({
                        "run_id":runtime.run_id,"status":runtime.status,
                        "waiting_for_children":runtime.waiting_for_children,
                        "waiting_for_bash":runtime.waiting_for_bash,"suspension":runtime.suspension
                    })
                });
                let messages: Vec<_> = session.messages.iter().rev().take(12).map(|message| json!({
                    "id":message.id,"role":message.role,"tool_call_id":message.tool_call_id,
                    "tool_success":message.tool_success,"content":diagnostic_prefix(&message.content,512)
                })).collect();
                let logs: Vec<_> = (1..=2)
                    .filter_map(|generation| {
                        let log = std::fs::read_to_string(
                            self.data.join(format!("host-{generation}.log")),
                        )
                        .ok()?;
                        Some(
                            json!({"generation":generation,"tail":log.lines().rev().take(12)
                        .map(|line| diagnostic_prefix(line,768)).collect::<Vec<_>>() }),
                        )
                    })
                    .collect();
                panic!(
                    "{reason}: timed out: {}",
                    json!({
                        "last_status":session.last_run_status(),"last_error":session.last_run_error(),
                        "pending_question":session.pending_question,"runtime":runtime,"inbox":backlog,
                        "admission":session.session_inbox_admission(),"messages_newest_first":messages,
                        "child_calls":self.probe.child_calls.load(Ordering::SeqCst),
                        "input_calls":self.probe.input_calls.load(Ordering::SeqCst),
                        "provider_requests":self.probe.requests.lock().unwrap().clone(),
                        "child_ready":self.probe.child_ready.load(Ordering::SeqCst),
                        "root_ready":self.probe.root_ready.load(Ordering::SeqCst),"host_logs":logs
                    })
                );
            }
        }
    }

    async fn held_child(&mut self) -> String {
        let probe = self.probe.clone();
        let session = self
            .wait("Root waits for one actual Child", move |session| {
                probe.child_ready.load(Ordering::SeqCst)
                    && session.last_run_status().as_deref() == Some("suspended")
                    && session
                        .agent_runtime_state
                        .as_ref()
                        .and_then(|runtime| runtime.waiting_for_children.as_ref())
                        .is_some_and(|wait| wait.child_session_ids.len() == 1)
            })
            .await;
        assert!(
            !session.root_orchestration_only_enabled(),
            "ordinary Root retains its native tool surface"
        );
        session
            .agent_runtime_state
            .unwrap()
            .waiting_for_children
            .unwrap()
            .child_session_ids[0]
            .clone()
    }

    async fn guidance(&self, id: &str, text: &str) {
        self.guidance_mode(id, text, "after_round").await;
    }

    async fn guidance_mode(&self, id: &str, text: &str, mode: &str) {
        let response = self
            .client
            .post(format!("{}/sessions/{ROOT_ID}/guidance", self.base))
            .json(&json!({"id":id,"text":text,"mode":mode}))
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

    async fn admitted_once(&self, id: &str, text: &str) {
        let store = Arc::new(SessionStoreV2::new(self.data.clone()).await.unwrap());
        let session = store.load_session(ROOT_ID).await.unwrap().unwrap();
        let matches: Vec<_> = session
            .messages
            .iter()
            .filter(|message| message.id == id)
            .collect();
        assert_eq!(
            matches.len(),
            1,
            "stable input id has one canonical transcript entry"
        );
        assert_eq!(matches[0].role, Role::User);
        assert_eq!(matches[0].content, text);
        let envelope: SessionMessageEnvelope = serde_json::from_value(
            matches[0].metadata.as_ref().unwrap()["session_message"].clone(),
        )
        .unwrap();
        assert_eq!(envelope.id.as_str(), id);
        let id = SessionMessageId::parse(id).unwrap();
        assert!(session.session_inbox_admission().unwrap().contains(&id));
        let inbox = FileSessionInbox::new(store, Default::default());
        assert!(
            inbox.was_admitted(ROOT_ID, &id).await.unwrap(),
            "durable admission receipt agrees with transcript"
        );
        let backlog = inbox.inspect(ROOT_ID).await.unwrap();
        assert_eq!((backlog.pending, backlog.claimed), (0, 0));
    }

    async fn stop(&self) {
        let response = self
            .client
            .post(format!("{}/stop/{ROOT_ID}", self.base))
            .send()
            .await
            .unwrap();
        assert!(
            response.status().is_success(),
            "stop: {}",
            response.text().await.unwrap()
        );
    }

    async fn restart(&mut self) {
        let generation = self.host.as_ref().unwrap().generation() + 1;
        drop(self.host.take());
        self.host = Some(start_host(&self.data, generation));
        self.healthy().await;
    }

    async fn finish(&mut self) {
        self.probe.release_child.send_replace(true);
        self.probe.release_root.send_replace(true);
        drop(self.host.take());
        self.provider_handle.stop(false).await;
    }
}

fn has_reply(session: &Session, text: &str) -> bool {
    session
        .messages
        .iter()
        .any(|message| message.role == Role::Assistant && message.content == text)
}

fn outcomes(session: &Session) -> Vec<bamboo_domain::SessionChildOutcome> {
    session
        .messages
        .iter()
        .filter_map(|message| {
            let envelope: SessionMessageEnvelope =
                serde_json::from_value(message.metadata.as_ref()?.get("session_message")?.clone())
                    .ok()?;
            match envelope.body {
                bamboo_domain::SessionMessageBody::ChildOutcome(outcome) => Some(outcome),
                _ => None,
            }
        })
        .collect()
}

#[actix_web::test]
async fn waiting_ordinary_root_handles_durable_input_retains_child_result_and_restart_dedupes() {
    let mut fixture = Fixture::new(Case::Input).await;
    let child_id = fixture.held_child().await;
    fixture.guidance(INPUT_ID, INPUT).await;
    fixture
        .wait(
            "durable input executes while original Child remains held",
            |session| has_reply(session, INPUT_REPLY),
        )
        .await;
    assert!(
        !*fixture.probe.release_child.borrow(),
        "Child is still held at input execution"
    );
    fixture.admitted_once(INPUT_ID, INPUT).await;
    fixture.probe.release_child.send_replace(true);
    let completed = fixture
        .wait("original Child result survives the new input", |session| {
            session.last_run_status().as_deref() == Some("completed")
                && has_reply(session, COLLECTED)
                && outcomes(session).len() == 1
        })
        .await;
    let result = &outcomes(&completed)[0];
    assert_eq!(result.child_session_id, child_id);
    assert_eq!(result.status, "completed");
    assert!(result.result.is_none());
    assert!(result.error.is_none());
    assert!(serde_json::to_vec(result).unwrap().len() <= 8192);
    let projection = child_projection(&result.provider_message.as_ref().unwrap().content.text)
        .expect("durable Child outcome carries the Host typed result projection");
    assert_eq!(projection["view"], "typed_result");
    assert_eq!(projection["available"], true);
    assert_eq!(projection["child_report"], child_report());
    assert_eq!(
        projection["host_observation"]["terminal_source"]["child_session_id"],
        child_id
    );
    fixture.admitted_once(INPUT_ID, INPUT).await;
    let calls = fixture.probe.input_calls.load(Ordering::SeqCst);

    // Restart after admission and Child finalization, keeping Child recovery
    // outside this Root-input slice. The same sender id remains deduplicated.
    fixture.restart().await;
    fixture.admitted_once(INPUT_ID, INPUT).await;
    fixture.guidance(INPUT_ID, INPUT).await;
    let replayed = fixture.canonical().await;
    fixture.admitted_once(INPUT_ID, INPUT).await;
    assert_eq!(outcomes(&replayed).len(), 1);
    assert_eq!(&outcomes(&replayed)[0], result);
    assert_eq!(fixture.probe.child_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.probe.input_calls.load(Ordering::SeqCst), calls);
    fixture.finish().await;
}

#[actix_web::test]
async fn child_lost_in_host_restart_resumes_the_ordinary_root_once() {
    use bamboo_domain::{ActorActivationStatus, ActorDirectoryPort};

    let mut fixture = Fixture::new(Case::OrphanedChild).await;
    let child_id = fixture.held_child().await;
    let waiting = fixture.canonical().await;
    let wait = waiting
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .unwrap();
    let store = SessionStoreV2::new(fixture.data.clone()).await.unwrap();
    let child = store.load_session(&child_id).await.unwrap().unwrap();
    let activation = store
        .inspect_actor(&child_id)
        .await
        .unwrap()
        .activation
        .unwrap();
    assert_eq!(activation.status, ActorActivationStatus::Running);
    assert_eq!(child.host_run_id(), Some(activation.run_id.as_str()));
    assert!(!child
        .metadata
        .contains_key("runtime.child_completion_source_v1"));
    let recovery_budget = (activation.lease_expires_at - chrono::Utc::now())
        .to_std()
        .unwrap()
        + Duration::from_secs(75);

    fixture.restart().await;
    let completed = fixture
        .wait_with_budget(
            recovery_budget,
            "Root receives the orphaned Child failure",
            |session| {
                session.last_run_status().as_deref() == Some("completed")
                    && has_reply(session, HANDLED_ORPHAN)
            },
        )
        .await;
    assert!(chrono::Utc::now() < wait.timeout_at.unwrap());
    assert!(completed
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .is_none());
    let outcomes_after_restart = outcomes(&fixture.canonical().await);
    assert_eq!(outcomes_after_restart.len(), 1);
    let outcome = &outcomes_after_restart[0];
    assert_eq!(outcome.child_session_id, child_id);
    assert_eq!(outcome.status, "error");
    assert!(outcome.error.as_ref().unwrap().contains(ORPHAN_FAILURE));
    assert!(outcome.result.is_none());
    assert_eq!(
        store
            .inspect_actor(&child_id)
            .await
            .unwrap()
            .activation
            .unwrap()
            .status,
        ActorActivationStatus::Failed
    );

    fixture.restart().await;
    assert_eq!(outcomes(&fixture.canonical().await), outcomes_after_restart);
    assert_eq!(fixture.probe.child_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.probe.input_calls.load(Ordering::SeqCst), 1);
    fixture.finish().await;
}

#[actix_web::test]
async fn cancelled_root_provider_response_cannot_commit_over_successor_input() {
    let mut fixture = Fixture::new(Case::Cancel).await;
    fixture.held_child().await;
    let original_wait = serde_json::to_value(
        fixture
            .canonical()
            .await
            .agent_runtime_state
            .unwrap()
            .waiting_for_children
            .unwrap(),
    )
    .unwrap();
    fixture.guidance(INPUT_ID, INPUT).await;
    let probe = fixture.probe.clone();
    fixture
        .wait("Root provider holds the admitted input", move |_| {
            probe.root_ready.load(Ordering::SeqCst)
        })
        .await;
    fixture.admitted_once(INPUT_ID, INPUT).await;
    fixture.stop().await;
    fixture
        .wait("cancelled Root owner finalizes", |session| {
            session.last_run_status().as_deref() == Some("cancelled")
        })
        .await;
    fixture.guidance(SUCCESSOR_ID, SUCCESSOR).await;
    let successor = fixture
        .wait("successor input commits", |session| {
            has_reply(session, SUCCESSOR_REPLY)
                && session.last_run_status().as_deref() == Some("suspended")
        })
        .await;
    assert!(!*fixture.probe.release_child.borrow());
    assert_eq!(
        serde_json::to_value(
            successor
                .agent_runtime_state
                .as_ref()
                .unwrap()
                .waiting_for_children
                .as_ref()
                .unwrap()
        )
        .unwrap(),
        original_wait,
        "successor reasoning preserves the original held Child wait lease"
    );
    fixture.probe.release_root.send_replace(true);
    let probe = fixture.probe.clone();
    fixture
        .wait("cancelled provider emits its late response", move |_| {
            probe.late_response_emitted.load(Ordering::SeqCst)
        })
        .await;
    fixture.probe.release_child.send_replace(true);
    fixture
        .wait("original Child reaches the successor", |session| {
            outcomes(session).len() == 1
                && session.last_run_status().as_deref() == Some("completed")
        })
        .await;
    let canonical = fixture.canonical().await;
    assert!(
        !has_reply(&canonical, STALE_REPLY),
        "cancelled owner cannot append a late provider answer"
    );
    assert!(has_reply(&canonical, SUCCESSOR_REPLY));
    fixture.admitted_once(INPUT_ID, INPUT).await;
    fixture.admitted_once(SUCCESSOR_ID, SUCCESSOR).await;
    fixture.finish().await;
}

#[actix_web::test]
async fn root_input_tool_boundary_observes_permission_tightening() {
    let mut fixture = Fixture::new(Case::Permission).await;
    fixture.held_child().await;
    fixture.guidance(INPUT_ID, INPUT).await;
    let probe = fixture.probe.clone();
    fixture
        .wait(
            "Root input provider holds the next tool boundary",
            move |_| probe.root_ready.load(Ordering::SeqCst),
        )
        .await;
    let authority_path = fixture
        .data
        .join("sessions")
        .join(ROOT_ID)
        .join("actor-authority.json");
    let authority = || {
        let entry: bamboo_domain::ActorDirectoryEntry =
            serde_json::from_slice(&std::fs::read(&authority_path).unwrap()).unwrap();
        entry.validate().unwrap();
        entry
    };
    let original_run_id = authority().activation.unwrap().run_id;
    let before_tightening = fixture.canonical().await;
    assert_eq!(
        before_tightening
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .effective_permission_mode(),
        bamboo_domain::SessionPermissionMode::Bypass,
        "the fixture must actually tighten an existing bypass grant"
    );
    let original_user_ids: Vec<_> = before_tightening
        .messages
        .iter()
        .filter(|message| message.role == Role::User)
        .map(|message| message.id.clone())
        .collect();
    let version = before_tightening.metadata_version;
    let response = fixture
        .client
        .patch(format!("{}/sessions/{ROOT_ID}", fixture.base))
        .header("If-Match", version.to_string())
        .json(&json!({"permission_mode":"default"}))
        .send()
        .await
        .unwrap();
    assert!(
        response.status().is_success(),
        "permission PATCH: {}",
        response.text().await.unwrap()
    );
    fixture.probe.release_root.send_replace(true);
    let sentinel = fixture.probe.workspace.join("permission-boundary.txt");
    // Ordinary tools retain this owner and consult the current permission
    // gate. Tightening bypass must park the original Write without executing
    // it, starting a replacement run, or replaying its acknowledged input.
    let parked = fixture
        .wait(
            "the original Write asks for approval after bypass is removed",
            move |session| {
                assert!(
                    !sentinel.exists(),
                    "tightened permission must prevent the Write"
                );
                session
                    .pending_question
                    .as_ref()
                    .is_some_and(|question| question.tool_call_id == WRITE_CALL)
            },
        )
        .await;
    assert_eq!(
        authority().activation.as_ref().unwrap().run_id,
        original_run_id
    );
    assert_eq!(
        fixture.probe.input_calls.load(Ordering::SeqCst),
        1,
        "tightening must not replay the already acknowledged input"
    );
    assert_eq!(
        parked
            .messages
            .iter()
            .filter(|message| message.role == Role::User)
            .map(|message| message.id.clone())
            .collect::<Vec<_>>(),
        original_user_ids
    );
    assert_eq!(
        parked
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .effective_permission_mode(),
        bamboo_domain::SessionPermissionMode::Default
    );
    let permission_result = parked
        .messages
        .iter()
        .find(|message| {
            message.role == Role::Tool && message.tool_call_id.as_deref() == Some(WRITE_CALL)
        })
        .expect("the attempted Write has a canonical permission result");
    let payload: Value = serde_json::from_str(&permission_result.content).unwrap();
    assert_eq!(payload["status"], "awaiting_permission_approval");
    fixture.admitted_once(INPUT_ID, INPUT).await;
    fixture.finish().await;
}

#[actix_web::test]
async fn pending_root_input_survives_host_restart_and_same_id_retry_admits_once() {
    let mut fixture = Fixture::new(Case::PendingRestart).await;
    let probe = fixture.probe.clone();
    fixture
        .wait("initial Root provider boundary is held", move |_| {
            probe.root_ready.load(Ordering::SeqCst)
        })
        .await;
    fixture.guidance_mode(INPUT_ID, INPUT, "after_run").await;
    let before = fixture.canonical().await;
    assert!(!before.messages.iter().any(|message| message.id == INPUT_ID));
    let store = Arc::new(SessionStoreV2::new(fixture.data.clone()).await.unwrap());
    let inbox = FileSessionInbox::new(store, Default::default());
    let backlog = inbox.inspect(ROOT_ID).await.unwrap();
    assert_eq!((backlog.pending, backlog.claimed), (1, 0));
    assert!(!inbox
        .was_admitted(ROOT_ID, &SessionMessageId::parse(INPUT_ID).unwrap())
        .await
        .unwrap());
    let pending: Value = fixture
        .client
        .get(format!("{}/sessions/{ROOT_ID}/guidance", fixture.base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pending["messages"].as_array().unwrap().len(), 1);
    assert_eq!(pending["messages"][0]["id"], INPUT_ID);
    assert_eq!(pending["messages"][0]["text"], INPUT);

    // The Host dies before this input reaches a transcript writer. Reopening
    // the same data directory and retrying the sender's existing id must
    // activate the recovered durable delivery without another Chat append.
    fixture.restart().await;
    fixture.guidance_mode(INPUT_ID, INPUT, "after_run").await;
    fixture
        .wait(
            "recovered pending input executes after Host restart",
            |session| {
                session.last_run_status().as_deref() == Some("completed")
                    && has_reply(session, INPUT_REPLY)
            },
        )
        .await;
    fixture.admitted_once(INPUT_ID, INPUT).await;
    assert_eq!(fixture.probe.input_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.probe.child_calls.load(Ordering::SeqCst), 0);
    fixture.probe.release_root.send_replace(true);
    let probe = fixture.probe.clone();
    fixture
        .wait(
            "pre-restart provider emits its obsolete response",
            move |_| probe.late_response_emitted.load(Ordering::SeqCst),
        )
        .await;
    assert!(!has_reply(&fixture.canonical().await, STALE_REPLY));
    fixture.admitted_once(INPUT_ID, INPUT).await;
    fixture.finish().await;
}
