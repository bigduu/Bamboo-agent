//! Real Host, Inbox, Project Manager and Work Session with model responses at the HTTP boundary.
use super::*;
use bamboo_domain::{ProjectId, ProjectSidebar, ProjectSidebarSection, SessionKind};
use bamboo_llm::Config;
use bamboo_server::AppState;
use bamboo_tickets::{Authority, DraftBrief, DraftSource, TicketService};
use tokio::sync::oneshot;
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, Request, ResponseTemplate,
};

const FAST: &str = "fixture-fast-scanner";
const CHAT: &str = "fixture-project-manager";
const TITLE: &str = "Installation documentation";
const OBJECTIVE: &str = "Draft a checklist for a fresh Bodhi desktop installation on macOS ARM64. Assume a signed drag-and-drop disk image containing Bodhi.app. Produce text only.";
const REASON: &str =
    "Ready with accepted dependencies, an allowed tool contract, and a prepared worktree.";
const MODEL_VETO: &str = "The card cannot start without seeing the file contents.";
const SUMMARY: &str = "Summarize the installer instructions for macOS users.";
const SOURCE_FILE: &str = "installer-notes.md";
const OTHER_CARD: &str = "Out-of-project fixture title";
const DRAFT_CARD: &str = "Local draft fixture title";
const SECTION: &str = "section:3017e5df-00b9-4a37-99a0-9fb43af12098";
const CHECKLIST: &str = concat!(
    "- Verify macOS ARM64 and obtain the signed Bodhi disk image.\n",
    "- Mount the disk image and drag Bodhi.app into Applications.\n",
    "- Eject the image, launch Bodhi, and verify the main window opens.",
);

pub(super) fn stream_body(delta: Value, finish: &str) -> String {
    let start = json!({"choices":[{"index":0,"delta":delta,"finish_reason":null}]});
    let stop = json!({"choices":[{"index":0,"delta":{},"finish_reason":finish}]});
    let usage = json!({"choices":[],"usage":{"prompt_tokens":101,"completion_tokens":23,"total_tokens":124}});
    format!("data: {start}\n\ndata: {stop}\n\ndata: {usage}\n\ndata: [DONE]\n\n")
}

fn stream(delta: Value, finish: &str) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_raw(stream_body(delta, finish), "text/event-stream")
}

fn tool(id: &str, name: &str, arguments: Value) -> ResponseTemplate {
    let id = format!("{id}-{}", uuid::Uuid::new_v4());
    stream(
        json!({"tool_calls":[{"index":0,"id":id,"type":"function","function":{
            "name":name,"arguments":arguments.to_string()
        }}]}),
        "tool_calls",
    )
}

fn tool_result<'a>(body: &'a Value, id: &str) -> Option<&'a Value> {
    let prefix = format!("{id}-");
    body["messages"]
        .as_array()?
        .iter()
        .rev()
        // A runtime context refresh may follow the tool receipt in a user
        // message. Only a new instruction starts the next fixture turn.
        .take_while(|message| {
            message["role"] != "user"
                || message["content"].as_str().is_some_and(|text| {
                    text.starts_with("<!-- BAMBOO_MODEL_CONTEXT_EVENT_START -->\n")
                        && text.ends_with("<!-- BAMBOO_MODEL_CONTEXT_EVENT_END -->")
                })
        })
        .find(|message| {
            message["role"] == "tool"
                && message["tool_call_id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with(&prefix))
        })
}

#[actix_web::test]
async fn fixture_keeps_tool_receipts_across_context_refreshes_only_within_one_turn() {
    let mut body = json!({"messages":[
        {"role":"user","content":"First instruction"},
        {"role":"tool","tool_call_id":"fixture-1","content":"Task updated"},
        {"role":"user","content":"<!-- BAMBOO_MODEL_CONTEXT_EVENT_START -->\nsnapshot\n<!-- BAMBOO_MODEL_CONTEXT_EVENT_END -->"}
    ]});
    assert!(tool_result(&body, "fixture").is_some());
    body["messages"].as_array_mut().unwrap().push(json!({
        "role":"user", "content":"Next instruction"
    }));
    assert!(tool_result(&body, "fixture").is_none());
}

fn scan_request(body: &Value) -> bool {
    body["messages"][0]["content"]
        .as_str()
        .is_some_and(|prompt| prompt.contains("Summarize the requested deliverable"))
}

fn assistant_text(text: &str) -> ResponseTemplate {
    stream(json!({"content":text}), "stop")
}

pub(super) async fn host_for_scan(
    root: &std::path::Path,
    endpoint: &str,
    worker_endpoint: Option<&str>,
) -> AppState {
    let mut config: Config = serde_json::from_value(json!({
        "provider":"fixture-account",
        "default_provider_instance":"fixture-account",
        "features":{"ticket_mutation":true,"ticket_dispatch":true},
        "provider_instances":{"fixture-account":{
            "provider_type":"openai","enabled":true,"api_key":"synthetic-http-fixture",
            "base_url":endpoint,"model":CHAT,"runtime_models":[CHAT,FAST]
        }},
        "defaults":{"chat":{"provider":"fixture-account","model":CHAT},
            "fast":{"provider":"fixture-account","model":FAST}},
        "run_budget":{"max_rounds":8}
    }))
    .unwrap();
    if let Some(endpoint) = worker_endpoint {
        config.features.work_execution.max_parallel = std::num::NonZeroU32::new(3);
        config.provider_instances.insert(
            "gated-worker".into(),
            serde_json::from_value(json!({
                "provider_type":"openai", "enabled":true, "api_key":"synthetic-http-fixture",
                "base_url":endpoint, "model":FAST, "runtime_models":[FAST]
            }))
            .unwrap(),
        );
        config.defaults.as_mut().unwrap().fast =
            Some(bamboo_domain::ProviderModelRef::new("gated-worker", FAST));
    }
    let memory = config.memory_mut().get_or_insert_with(Default::default);
    memory.auto_dream_enabled = false;
    memory.gardener_enabled = false;
    memory.dedup_gardener_enabled = false;
    memory.ledger_gardener_enabled = false;
    memory.ledger_distillation_enabled = false;
    memory.granularity_freshness_gardener_enabled = false;
    AppState::new_with_provider_and_memory_store(
        root.to_owned(),
        config,
        Arc::new(LocalProvider {
            requests: mpsc::unbounded_channel().0,
            calls: AtomicUsize::new(0),
            max_requests: 0,
        }),
        bamboo_memory::memory_store::MemoryStore::new(root.join("jiandu")),
    )
    .await
    .unwrap()
}

pub(super) fn create_work(
    service: &TicketService,
    owner: &Authority,
    project: &ProjectId,
    title: &str,
    ready: bool,
    input: Option<&str>,
    depends_on: &[String],
) -> String {
    let mut allowed_tools = BTreeSet::from(["Task".into()]);
    if input.is_some() {
        allowed_tools.insert("Read".into());
    }
    let mut operations = vec![
        Operation::Create {
            temp_id: "work".into(),
            kind: TicketKind::Work,
            parent: None,
            contract: Contract {
                title: title.into(),
                objective: OBJECTIVE.into(),
                constraints: vec!["Do not modify the repository.".into()],
                acceptance: vec!["Include prerequisites, installation, and launch checks.".into()],
                user_acceptance_required: true,
                allowed_tools,
            },
            depends_on: depends_on.iter().cloned().collect(),
        },
        Operation::AssociateProject {
            ticket_id: "work".into(),
            project_id: project.clone(),
        },
    ];
    if let Some(path) = input {
        operations.push(Operation::SetDraftBrief {
            work_id: "work".into(),
            brief: DraftBrief {
                source_session_id: "fixture".into(),
                facts: Vec::new(),
                decisions: Vec::new(),
                open_questions: Vec::new(),
                required_files: BTreeSet::from([path.into()]),
                sources: vec![DraftSource {
                    message_id: "source".into(),
                    content_sha256: content_hash(OBJECTIVE.as_bytes()),
                }],
            },
        });
    }
    if ready {
        operations.push(Operation::Ready {
            work_id: "work".into(),
        });
    }
    let command = service
        .prepare_command(owner, &uuid::Uuid::new_v4().to_string(), operations)
        .unwrap();
    service.work_update(owner, &command).unwrap().ids["work"].clone()
}

macro_rules! read_scan {
    ($app:ident, $route:ident) => {
        read_scan!($app, $route, StatusCode::OK)
    };
    ($app:ident, $route:ident, $status:expr) => {{
        let response = test::call_service(
            &$app,
            test::TestRequest::get()
                .uri(&$route)
                .peer_addr("127.0.0.1:5700".parse().unwrap())
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), $status);
        test::read_body_json::<Value, _>(response).await
    }};
}

#[actix_web::test]
async fn status_reads_the_committed_scan_while_another_writer_holds_the_lock() {
    use fs2::FileExt;
    use std::fs::{self, OpenOptions};

    let home = tempfile::tempdir().unwrap();
    let root = home.path().canonicalize().unwrap();
    let server = MockServer::start().await;
    let state = web::Data::new(Box::pin(host_for_scan(&root, &server.uri(), None)).await);
    let project = state.project_store.create("Scan status", None).unwrap();
    let route = format!("/api/v1/projects/{}/scan", project.id);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let directory = root.join("orchestration");
    fs::create_dir_all(&directory).unwrap();
    let hold_writer = || {
        let lock_path = directory.join("project-scan-v1.lock");
        tokio::task::spawn_blocking(move || {
            let writer = OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(lock_path)
                .unwrap();
            FileExt::lock_exclusive(&writer).unwrap();
            writer
        })
    };
    let target = directory.join("project-scan-v1.json");

    let writer = hold_writer().await.unwrap();
    assert_eq!(read_scan!(app, route)["mode"], "off");
    assert!(!target.exists());
    FileExt::unlock(&writer).unwrap();
    drop(writer);

    owner_post!(app, &route, &json!({"action":"enable"}), StatusCode::OK);
    let paused = owner_post!(app, &route, &json!({"action":"pause"}), StatusCode::OK);
    assert_eq!(paused["mode"], "paused");
    let writer = hold_writer().await.unwrap();
    assert_eq!(read_scan!(app, route), paused);
    let conflict = owner_post!(
        app,
        &route,
        &json!({"action":"disable"}),
        StatusCode::CONFLICT
    );
    assert_eq!(conflict["error"]["message"], "revision_conflict");
    assert_eq!(read_scan!(app, route), paused);
    FileExt::unlock(&writer).unwrap();
    drop(writer);

    let off = owner_post!(app, &route, &json!({"action":"disable"}), StatusCode::OK);
    assert_eq!(off["mode"], "off");
    assert_eq!(read_scan!(app, route), off);
    for invalid in ["{", r#"{"version":2,"projects":{}}"#] {
        fs::write(&target, invalid).unwrap();
        read_scan!(app, route, StatusCode::SERVICE_UNAVAILABLE);
    }
    drop(app);
    state.shutdown().await;
}

async fn wait_for_request(server: &MockServer, predicate: impl Fn(&Value) -> bool) -> Value {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(body) = server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .filter_map(|request| request.body_json::<Value>().ok())
                .find(|body| predicate(body))
            {
                break body;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("a model request with the expected context")
}

type WorkerRequest = (Value, oneshot::Sender<String>);

fn worker_work_id(service: &TicketService, body: &Value) -> String {
    let assignment = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|message| {
            let (_, packet) = message["content"].as_str()?.rsplit_once("\n\n")?;
            serde_json::from_str::<bamboo_tickets::WorkContextPacket>(packet)
                .ok()
                .map(|packet| packet.assignment_id)
        })
        .expect("a native Worker receives its bound Work packet");
    service.published().unwrap().1.assignments[&assignment]
        .work_id
        .clone()
}

struct RefillProgress<'a> {
    service: &'a TicketService,
    root: &'a std::path::Path,
    project: &'a ProjectId,
    summaries: &'a AtomicUsize,
    workers: &'a AtomicUsize,
}

impl RefillProgress<'_> {
    fn committed_state(&self) -> Value {
        let saved = std::fs::read(self.root.join("orchestration/project-scan-v1.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
        let scan = saved
            .as_ref()
            .map(|saved| &saved["projects"][self.project.as_str()]);
        let ledger = self.service.published().map(|(commit, snapshot)| {
            let cards: Vec<_> = snapshot
                .tickets
                .values()
                .filter(|work| snapshot.project.links.get(&work.id) == Some(self.project))
                .map(|work| {
                    let assignment = work.active_assignment.as_ref()
                        .and_then(|id| snapshot.assignments.get(id));
                    json!({
                        "id": work.id, "title": work.contract.title, "state": work.state,
                        "assignment": work.active_assignment,
                        "assignment_state": assignment.map(|assignment| assignment.state),
                        "runtime": assignment.is_some_and(|assignment| assignment.runtime.is_some()),
                    })
                })
                .collect();
            json!({
                "commit": commit, "seq": snapshot.seq,
                "occupied_slots": snapshot.occupied_dispatch_slots(), "cards": cards,
            })
        });
        json!({
            "ledger": ledger.unwrap_or_else(|error| json!({ "error": error.to_string() })),
            "scan": scan,
            "summary_requests": self.summaries.load(Ordering::Relaxed),
            "worker_requests": self.workers.load(Ordering::Relaxed),
        })
    }
}

async fn next_worker(
    requests: &mut mpsc::UnboundedReceiver<WorkerRequest>,
    progress: &RefillProgress<'_>,
    phase: &str,
    expected: &str,
) -> oneshot::Sender<String> {
    let (body, reply) = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{phase}: Worker {expected} missed the deadline: {}",
                progress.committed_state()
            )
        })
        .expect("the Worker request gate is open");
    assert_eq!(worker_work_id(progress.service, &body), expected, "{phase}");
    reply
}

async fn submit_gated_work(
    progress: &RefillProgress<'_>,
    requests: &mut mpsc::UnboundedReceiver<WorkerRequest>,
    work: &str,
    reply: oneshot::Sender<String>,
) -> String {
    let tasks =
        json!({"tasks":[{"id":"done","content":"Write the checklist","status":"completed"}]});
    reply.send(stream_body(
        json!({"tool_calls":[{"index":0,"id":"fixture-refill-task","type":"function","function":{
            "name":"Task","arguments":tasks.to_string()
        }}]}),
        "tool_calls",
    )).unwrap();
    let reply = next_worker(requests, progress, "continue after Task", work).await;
    reply
        .send(stream_body(json!({"content":CHECKLIST}), "stop"))
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = progress.service.published().unwrap().1;
            let ticket = &snapshot.tickets[work];
            if ticket.state == WorkState::Submitted {
                break ticket.current_submission.clone().unwrap();
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "Worker {work} did not publish a Submission: {}",
            progress.committed_state()
        )
    })
}

#[actix_web::test]
async fn project_scan_starts_work_when_the_manager_responds_without_tools() {
    const REPLY: &str = "I have read the update.";
    let home = managed_work_home();
    let root = home.path().canonicalize().unwrap();
    let workspace = execution_workspace(&root);
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(|request: &Request| {
            let body: Value = request.body_json().unwrap();
            assert_eq!(body["model"], CHAT);
            if body["messages"].as_array().unwrap().iter().any(|message| {
                message["content"]
                    .as_str()
                    .is_some_and(|content| content.contains("Project scan dispatched Work"))
            }) {
                return assistant_text(REPLY);
            }
            if tool_result(&body, "fixture-text-only-task").is_some() {
                assistant_text(CHECKLIST)
            } else {
                tool(
                    "fixture-text-only-task",
                    "Task",
                    json!({ "tasks": [{ "id": "done", "content": "Write the checklist", "status": "completed" }] }),
                )
            }
        })
        .mount(&server)
        .await;
    let state = web::Data::new(Box::pin(host_for_scan(&root, &server.uri(), None)).await);
    state.config.write().await.defaults.as_mut().unwrap().fast = None;
    let project = state
        .project_store
        .create_with_project_path(
            "Text-only scan Manager",
            None,
            workspace.repo,
            vec![WorkspaceBinding {
                path: workspace.worktree,
                label: None,
                git_common_dir: None,
            }],
        )
        .unwrap();
    let (service, owner) = state
        .tickets
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    let work = create_work(&service, &owner, &project.id, TITLE, true, None, &[]);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let route = format!("/api/v1/projects/{}/scan", project.id);
    let manager_route = format!("/api/v1/projects/{}/manager", project.id);
    let manager = owner_post!(app, &manager_route, &json!({}), StatusCode::OK);
    let manager_id = manager["session_id"].as_str().unwrap();
    let enabled = owner_post!(app, &route, &json!({"action":"enable"}), StatusCode::OK);
    assert_eq!(enabled["model_required"], false);
    assert!(enabled["model"].is_null());
    tokio::time::timeout(WAIT, async {
        loop {
            let session = state
                .storage
                .load_session(manager_id)
                .await
                .unwrap()
                .unwrap();
            if session
                .messages
                .iter()
                .any(|message| message.role == Role::Assistant && message.content.contains(REPLY))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("the Manager receives the scan notification and answers without tools");

    let launched = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = service.published().unwrap().1;
            if let Some(assignment) = snapshot
                .assignments
                .values()
                .find(|assignment| assignment.work_id == work && assignment.runtime.is_some())
            {
                break assignment.runtime.as_ref().unwrap().session_id.clone();
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await;
    let scan = read_scan!(app, route);
    let assignment_count = service.published().unwrap().1.assignments.len();
    let worker = match launched {
        Ok(worker) => state.storage.load_session(&worker).await.unwrap(),
        Err(_) => None,
    };
    drop(app);
    state.shutdown().await;
    let worker = worker.unwrap_or_else(|| {
        panic!(
            "Worker missing after a text-only reply. Scan: {scan}. Assignments: {assignment_count}"
        )
    });
    assert_eq!(scan["last_dispatch"]["worker_session_id"], worker.id);
    assert_eq!(scan["last_dispatch"]["work_id"], work);
    assert_eq!(scan["usage"]["model_requests"], 0);
    assert_eq!(assignment_count, 1);
}

#[actix_web::test]
async fn project_scan_refills_three_slots_before_the_periodic_scan() {
    use actix_web::{HttpResponse, HttpServer};
    use std::fs;

    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let home = managed_work_home();
    let root = home.path().canonicalize().unwrap();
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(503).set_delay(Duration::from_secs(2)))
        .mount(&server)
        .await;
    let (send, mut requests) = mpsc::unbounded_channel::<WorkerRequest>();
    let (hold_summary, mut held_summary) = mpsc::unbounded_channel();
    let summaries = Arc::new(AtomicUsize::new(0));
    let worker_requests = Arc::new(AtomicUsize::new(0));
    let worker_request_count = worker_requests.clone();
    let summary_request_count = summaries.clone();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let worker_url = format!("http://{}", listener.local_addr().unwrap());
    let workers = HttpServer::new(move || {
        let send = send.clone();
        let hold_summary = hold_summary.clone();
        let summaries = summary_request_count.clone();
        let worker_requests = worker_request_count.clone();
        App::new().route(
            "/chat/completions",
            web::post().to(move |body: web::Json<Value>| {
                let send = send.clone();
                let hold_summary = hold_summary.clone();
                let summaries = summaries.clone();
                let worker_requests = worker_requests.clone();
                async move {
                    let body = body.into_inner();
                    assert_eq!(body["model"], FAST);
                    let stream = if scan_request(&body) {
                        if summaries.fetch_add(1, Ordering::Relaxed) == 0 {
                            let (release, wait) = oneshot::channel();
                            if hold_summary.send(release).is_err() || wait.await.is_err() {
                                return HttpResponse::ServiceUnavailable().finish();
                            }
                        }
                        stream_body(json!({"content":SUMMARY}), "stop")
                    } else {
                        worker_requests.fetch_add(1, Ordering::Relaxed);
                        let (reply, receive) = oneshot::channel();
                        if send.send((body, reply)).is_err() {
                            return HttpResponse::ServiceUnavailable().finish();
                        }
                        let Ok(stream) = receive.await else {
                            return HttpResponse::ServiceUnavailable().finish();
                        };
                        stream
                    };
                    HttpResponse::Ok()
                        .content_type("text/event-stream")
                        .body(stream)
                }
            }),
        )
    })
    .disable_signals()
    .workers(1)
    .listen(listener)
    .unwrap()
    .run();
    let worker_server = workers.handle();
    actix_web::rt::spawn(workers);
    let state =
        web::Data::new(Box::pin(host_for_scan(&root, &server.uri(), Some(&worker_url))).await);

    let workspace = execution_workspace(&root);
    let mut worktree_paths = vec![workspace.worktree];
    for index in 1..3 {
        let path = root.join(format!("scan-slot-{index}"));
        native_work::git(
            std::path::Path::new(&workspace.repo),
            &[
                "worktree",
                "add",
                "-b",
                &format!("scan-slot-{index}"),
                path.to_str().unwrap(),
                &workspace.base_commit,
            ],
        );
        worktree_paths.push(path.to_str().unwrap().into());
    }
    let project = state
        .project_store
        .create_with_project_path(
            "Scan capacity",
            None,
            workspace.repo,
            worktree_paths
                .iter()
                .map(|path| WorkspaceBinding {
                    path: path.clone(),
                    label: None,
                    git_common_dir: None,
                })
                .collect(),
        )
        .unwrap();
    let (service, owner) = state
        .tickets
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    let mut initial = Vec::new();
    // Add slot zero last. Its sole downstream dependency must put it
    // ahead of the older peers before the scan refills the other slots.
    for index in [1, 2, 0] {
        let path = &worktree_paths[index];
        let file = format!("slot-{index}.md");
        fs::write(std::path::Path::new(path).join(&file), CHECKLIST).unwrap();
        initial.push(create_work(
            &service,
            &owner,
            &project.id,
            &format!("Slot {index}"),
            true,
            Some(&file),
            &[],
        ));
    }
    initial.rotate_right(1);
    let first = &initial[0];
    let queued = create_work(
        &service,
        &owner,
        &project.id,
        "Queued Work",
        true,
        Some("slot-0.md"),
        &[],
    );
    let dependent = create_work(
        &service,
        &owner,
        &project.id,
        "Dependent Work",
        true,
        Some("slot-0.md"),
        std::slice::from_ref(first),
    );
    let route = format!("/api/v1/projects/{}/scan", project.id);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let manager_route = format!("/api/v1/projects/{}/manager", project.id);
    let manager = owner_post!(app, &manager_route, &json!({}), StatusCode::OK);
    let manager_id = manager["session_id"].as_str().unwrap();
    let inbox = root.join("sessions").join(manager_id).join("inbox");
    let watermark = inbox.join("activation-generation");
    fs::create_dir_all(&watermark).unwrap();
    owner_post!(app, &route, &json!({"action":"enable"}), StatusCode::OK);
    let progress = RefillProgress {
        service: &service,
        root: &root,
        project: &project.id,
        summaries: &summaries,
        workers: &worker_requests,
    };
    let mut held = BTreeMap::new();
    for expected in &initial {
        let reply = next_worker(&mut requests, &progress, "initial fill", expected).await;
        assert!(held.insert(expected.clone(), reply).is_none());
    }
    let release = tokio::time::timeout(WAIT, held_summary.recv())
        .await
        .unwrap()
        .expect("the first optional summary was still pending when all slots filled");
    let scan = read_scan!(app, route);
    assert_eq!(scan["in_flight"], true);
    assert_eq!(scan["usage"]["model_requests"], 1);
    assert_eq!(scan["usage"]["unknown_requests"], 1);
    let snapshot = service.published().unwrap().1;
    assert_eq!(snapshot.occupied_dispatch_slots(), 3);
    assert_eq!(snapshot.assignments.len(), 3);
    assert!(server.received_requests().await.unwrap().is_empty());
    release.send(()).unwrap();

    // Restore Manager Inbox activation after all three Work sessions actually
    // started. Retried reports keep their stable IDs and never create Work.
    fs::remove_dir(&watermark).unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let generation = state
                .session_inbox
                .inspect(manager_id)
                .await
                .unwrap()
                .generation;
            if generation >= 3 {
                assert_eq!(generation, 3);
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("each dispatched Worker gets one durable report");
    wait_for_request(&server, |body| body["model"] == CHAT).await;
    assert_eq!(service.published().unwrap().1.assignments.len(), 3);
    let original_assignment = snapshot.tickets[first].active_assignment.clone().unwrap();
    for work in [&queued, &dependent] {
        assert!(snapshot.tickets[work].active_assignment.is_none());
    }

    let submission =
        submit_gated_work(&progress, &mut requests, first, held.remove(first).unwrap()).await;
    let queued_reply =
        next_worker(&mut requests, &progress, "replace submitted Work", &queued).await;
    let snapshot = service.published().unwrap().1;
    assert_eq!(snapshot.occupied_dispatch_slots(), 3);
    assert!(snapshot.tickets[&dependent].active_assignment.is_none());

    let reject = service
        .prepare_command(
            &owner,
            "scan-return",
            vec![Operation::Reject {
                work_id: first.clone(),
                submission_id: submission,
                reason: "Revise this submitted checklist".into(),
            }],
        )
        .unwrap();
    owner_post!(app, "/api/v1/tickets/update", &reject, StatusCode::OK);
    let snapshot = service.published().unwrap().1;
    assert_eq!(snapshot.tickets[first].state, WorkState::Ready);
    assert!(snapshot.tickets[first].active_assignment.is_none());

    submit_gated_work(&progress, &mut requests, &queued, queued_reply).await;
    let rework_reply = next_worker(&mut requests, &progress, "start rejected Work", first).await;
    let snapshot = service.published().unwrap().1;
    let rework_assignment = snapshot.tickets[first].active_assignment.as_ref().unwrap();
    assert_ne!(rework_assignment, &original_assignment);
    assert_eq!(snapshot.occupied_dispatch_slots(), 3);

    let submission = submit_gated_work(&progress, &mut requests, first, rework_reply).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(250), requests.recv())
            .await
            .is_err()
    );
    let snapshot = service.published().unwrap().1;
    assert_eq!(snapshot.tickets[first].state, WorkState::Submitted);
    assert!(snapshot.tickets[&dependent].active_assignment.is_none());
    let accept = service
        .prepare_command(
            &owner,
            "scan-accept",
            vec![Operation::Accept {
                work_id: first.clone(),
                submission_id: submission,
                evidence: vec!["Owner reviewed the corrected checklist".into()],
            }],
        )
        .unwrap();
    owner_post!(app, "/api/v1/tickets/update", &accept, StatusCode::OK);
    let dependent_reply = next_worker(
        &mut requests,
        &progress,
        "start newly unblocked Work",
        &dependent,
    )
    .await;
    let finished = service.published().unwrap().1;
    assert_eq!(finished.tickets[first].state, WorkState::Accepted);
    assert_eq!(finished.occupied_dispatch_slots(), 3);
    assert_eq!(finished.assignments.len(), 6);
    owner_post!(app, &route, &json!({"action":"disable"}), StatusCode::OK);
    drop(dependent_reply);
    drop(held);
    drop(app);
    state.shutdown().await;
    worker_server.stop(false).await;
}

#[actix_web::test]
async fn background_project_scan_isolated_restartable_and_routes_the_original_card() {
    let home = managed_work_home();
    let root = home.path().canonicalize().unwrap();
    let workspace = execution_workspace(&root);
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(|request: &Request| {
            let body: Value = request.body_json().unwrap();
            if scan_request(&body) {
                return assistant_text(
                    &json!({"dispatchable":false,"reason":MODEL_VETO}).to_string(),
                );
            }
            if body["model"] == CHAT {
                return assistant_text("Recorded the dispatch report.");
            }
            worker_response(&body)
        })
        .mount(&server)
        .await;

    let (project_id, work, other, draft) = {
        let state = web::Data::new(Box::pin(host_for_scan(&root, &server.uri(), None)).await);
        let project = state
            .project_store
            .create_with_project_path(
                "Scan fixture",
                None,
                workspace.repo.clone(),
                vec![WorkspaceBinding {
                    path: workspace.worktree.clone(),
                    label: None,
                    git_common_dir: None,
                }],
            )
            .unwrap();
        let project = state
            .project_store
            .update(&project.id, project.revision, |manifest| {
                manifest.sidebar = Some(ProjectSidebar {
                    sections: vec![ProjectSidebarSection {
                        id: SECTION.into(),
                        name: "Documentation".into(),
                        description: None,
                    }],
                    ..Default::default()
                });
                Ok(())
            })
            .unwrap();
        let outside = state
            .project_store
            .create("Separate project", None)
            .unwrap();
        let (service, owner) = state
            .tickets
            .authority(Principal::User {
                user_id: "host-owner".into(),
            })
            .await
            .unwrap();
        let work = create_work(
            &service,
            &owner,
            &project.id,
            TITLE,
            true,
            Some(SOURCE_FILE),
            &[],
        );
        let draft = create_work(&service, &owner, &project.id, DRAFT_CARD, false, None, &[]);
        let other = create_work(&service, &owner, &outside.id, OTHER_CARD, true, None, &[]);
        let route = format!("/api/v1/projects/{}/scan", project.id);
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(bamboo_server::configure_routes),
        )
        .await;
        assert_eq!(read_scan!(app, route)["mode"], "off");
        owner_post!(app, &route, &json!({"action":"enable"}), StatusCode::OK);
        let blocked = tokio::time::timeout(WAIT, async {
            loop {
                let scan = read_scan!(app, route);
                if scan["last_result"] == "blocked" {
                    break scan;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await;
        let Ok(blocked) = blocked else {
            let scan = read_scan!(app, route);
            let (commit, snapshot) = service.published().unwrap();
            let card = &snapshot.tickets[&work];
            let provider_requests = server.received_requests().await.unwrap().len();
            panic!(
                "the Host did not report the absent declared file before {WAIT:?}; \
                 scan={scan}; commit={commit:?}; work={work}; state={:?}; \
                 active_assignment={:?}; provider_requests={provider_requests}",
                card.state, card.active_assignment,
            );
        };
        assert_eq!(blocked["last_check"]["work_id"], work);
        assert_eq!(
            blocked["last_check"]["blocker"],
            json!({
                "kind":"required_file_unavailable", "path":SOURCE_FILE,
            })
        );
        assert_eq!(blocked["usage"]["model_requests"], 0);
        assert!(server.received_requests().await.unwrap().is_empty());
        let committed = service.published().unwrap().1;
        assert_eq!(committed.tickets[&work].state, WorkState::Ready);
        assert!(committed.tickets[&work].active_assignment.is_none());
        owner_post!(app, &route, &json!({"action":"pause"}), StatusCode::OK);
        std::fs::write(
            std::path::Path::new(&workspace.worktree).join(SOURCE_FILE),
            CHECKLIST,
        )
        .unwrap();
        drop(app);
        state.shutdown().await;
        (project.id, work, other, draft)
    };

    let state = web::Data::new(Box::pin(host_for_scan(&root, &server.uri(), None)).await);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let route = format!("/api/v1/projects/{project_id}/scan");
    let (service, owner) = state
        .tickets
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    assert_eq!(read_scan!(app, route)["mode"], "paused");
    assert!(service.published().unwrap().1.assignments.is_empty());
    owner_post!(app, &route, &json!({"action":"resume"}), StatusCode::OK);
    let submitted = wait_for_submission(&service, &work).await;
    let submission = submitted.tickets[&work]
        .current_submission
        .as_ref()
        .unwrap();
    let facts = service
        .work_submission_facts(&owner, &work, submission, None)
        .unwrap()
        .data;
    assert_eq!(
        facts.submission.artifacts[0].sha256,
        content_hash(CHECKLIST.as_bytes())
    );
    assert_eq!(submitted.tickets[&other].state, WorkState::Ready);
    assert_eq!(submitted.tickets[&draft].state, WorkState::Draft);
    assert_eq!(submitted.assignments.len(), 1);
    let worker_id = &facts.assignment.runtime.as_ref().unwrap().session_id;
    let worker = state
        .storage
        .load_session(worker_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(worker.kind, SessionKind::Root);
    assert_eq!(
        worker.project_id_meta().as_deref(),
        Some(project_id.as_str())
    );
    let manifest = state.project_store.get(&project_id).unwrap();
    assert_eq!(
        manifest.sidebar.unwrap().session_sections[worker_id].as_deref(),
        Some(SECTION)
    );

    let scan = tokio::time::timeout(WAIT, async {
        loop {
            let scan = read_scan!(app, route);
            if scan["last_dispatch"]["worker_session_id"] == worker_id.as_str()
                && scan["usage"]["tokens"]["total_tokens"] == 124
            {
                break scan;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("the durable Worker and optional summary usage are visible");
    assert_eq!(scan["usage"]["model_requests"], 1);
    assert_eq!(scan["usage"]["unknown_requests"], 0);
    assert!(scan["last_check"]["summary"].is_null());
    owner_post!(app, &route, &json!({"action":"disable"}), StatusCode::OK);
    drop(app);
    state.shutdown().await;
}

pub(super) fn worker_response(body: &Value) -> ResponseTemplate {
    assert_eq!(body["model"], FAST);
    if tool_result(body, "fixture-worker-task").is_some() {
        assistant_text(CHECKLIST)
    } else {
        tool(
            "fixture-worker-task",
            "Task",
            json!({"tasks":[{"id":"done","content":"Write installation checklist","status":"completed"}]}),
        )
    }
}

async fn wait_for_submission(service: &TicketService, work: &str) -> bamboo_tickets::Snapshot {
    tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = service.published().unwrap().1;
            if snapshot.tickets[work].state == WorkState::Submitted {
                break snapshot;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("the original Work receives its submission")
}

#[actix_web::test]
async fn project_scan_recovers_a_completed_legacy_start_after_restart() {
    let home = managed_work_home();
    let root = home.path().canonicalize().unwrap();
    let workspace = execution_workspace(&root);
    let server = MockServer::start().await;
    let (project_id, work, notice, worker_id) = {
        let state = web::Data::new(Box::pin(host_for_scan(&root, &server.uri(), None)).await);
        let project = state
            .project_store
            .create_with_project_path(
                "Legacy notified Work",
                None,
                workspace.repo,
                vec![WorkspaceBinding {
                    path: workspace.worktree,
                    label: None,
                    git_common_dir: None,
                }],
            )
            .unwrap();
        let project = state
            .project_store
            .update(&project.id, project.revision, |project| {
                project.sidebar = Some(ProjectSidebar {
                    sections: vec![
                        ProjectSidebarSection {
                            id: SECTION.into(),
                            name: "Documentation".into(),
                            description: None,
                        },
                        ProjectSidebarSection {
                            id: "section:3d3af8c9-2f90-42e9-a03c-abca34574ea7".into(),
                            name: "Testing".into(),
                            description: None,
                        },
                    ],
                    ..Default::default()
                });
                Ok(())
            })
            .unwrap();
        let outside = state.project_store.create("Out of scope", None).unwrap();
        let (service, owner) = state
            .tickets
            .authority(Principal::User {
                user_id: "host-owner".into(),
            })
            .await
            .unwrap();
        let work = create_work(&service, &owner, &project.id, TITLE, true, None, &[]);
        let other = create_work(&service, &owner, &outside.id, OTHER_CARD, true, None, &[]);
        let work_for_manager = work.clone();
        let other_for_manager = other.clone();
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(move |request: &Request| {
                let body: Value = request.body_json().unwrap();
                if body["model"] == FAST {
                    return worker_response(&body);
                }
                assert_eq!(body["model"], CHAT);
                assert!(body["messages"].to_string().contains(REASON));
                if tool_result(&body, "legacy-start").is_some() {
                    return assistant_text("Work started.");
                }
                if let Some(result) = tool_result(&body, "legacy-outside-project") {
                    assert!(result["content"]
                        .to_string()
                        .contains("Ticket is outside this Project"));
                    return tool(
                        "legacy-start",
                        "project_manager_work",
                        json!({
                            "action":"start", "work_id":work_for_manager,
                            "section_id":SECTION, "operation_id":uuid::Uuid::new_v4(),
                        }),
                    );
                }
                if body["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|item| item["function"]["name"] == "project_manager_work")
                {
                    return tool(
                        "legacy-outside-project",
                        "project_manager_work",
                        json!({
                            "action":"start", "work_id":other_for_manager,
                            "section_id":SECTION, "operation_id":uuid::Uuid::new_v4(),
                        }),
                    );
                }
                tool(
                    "legacy-discover",
                    "discover_capabilities",
                    json!({"query":"project_manager_work"}),
                )
            })
            .mount(&server)
            .await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(bamboo_server::configure_routes),
        )
        .await;
        let manager_route = format!("/api/v1/projects/{}/manager", project.id);
        let scan_route = format!("/api/v1/projects/{}/scan", project.id);
        let manager = owner_post!(app, &manager_route, &json!({}), StatusCode::OK);
        owner_post!(
            app,
            &scan_route,
            &json!({"action":"enable"}),
            StatusCode::OK
        );
        tokio::time::timeout(WAIT, async {
            while read_scan!(app, scan_route)["last_check"]["blocker"]["kind"]
                != "section_choice_required"
            {
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .expect("auto-dispatch waits for an explicit choice between Sections");
        let before = service.published().unwrap().1;
        assert!(before.assignments.is_empty());
        assert!(server.received_requests().await.unwrap().is_empty());
        // Seed only the version-one scan handoff. The Manager still has to
        // commit Start through its real tool and the Host has to run the Work.
        let saved: Value = serde_json::from_slice(
            &std::fs::read(root.join("orchestration/project-scan-v1.json")).unwrap(),
        )
        .unwrap();
        let notice = json!({
            "permit": {
                "project_id": project.id, "work_id": work,
                "record_revision": before.tickets[&work].record_revision,
                "epoch": saved["projects"][project.id.as_str()]["epoch"],
                "call_id": uuid::Uuid::new_v4(),
            },
            "manager_id": manager["session_id"], "manager_created_at": manager["created_at"],
            "created_at": chrono::Utc::now(),
        });
        restore_scan_handoff(
            &root,
            &project.id,
            json!({
                "state":"pending", "notice":notice,
            }),
            "pending",
        )
        .await;
        let completed = wait_for_submission(&service, &work).await;
        assert_eq!(completed.tickets[&other].state, WorkState::Ready);
        assert_eq!(completed.assignments.len(), 1);
        let worker_id = completed
            .assignments
            .values()
            .next()
            .unwrap()
            .runtime
            .as_ref()
            .unwrap()
            .session_id
            .clone();
        drop(app);
        state.shutdown().await;
        (project.id, work, notice, worker_id)
    };

    // Simulate a restart in the window after the Worker finished but before
    // the scan checkpoint recognized the exact legacy Start.
    restore_scan_handoff(
        &root,
        &project_id,
        json!({
            "state":"notified", "notice":notice,
            "expires_at": chrono::Utc::now() + chrono::Duration::minutes(2),
        }),
        "notified",
    )
    .await;
    let state = web::Data::new(Box::pin(host_for_scan(&root, &server.uri(), None)).await);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let route = format!("/api/v1/projects/{project_id}/scan");
    let cold = read_scan!(app, route);
    assert_eq!(cold["mode"], "paused", "{cold}");
    assert_eq!(cold["activity_paused"], false);
    assert!(cold["next_at"].is_null() && cold["last_dispatch"].is_null());
    owner_post!(app, &route, &json!({"action":"resume"}), StatusCode::OK);
    let scan = tokio::time::timeout(WAIT, async {
        loop {
            let scan = read_scan!(app, route);
            if scan["last_dispatch"]["worker_session_id"] == worker_id {
                break scan;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("the restarted scan recognizes the Worker from the committed Start");
    assert_eq!(scan["last_dispatch"]["work_id"], work);
    let (service, _) = state.tickets.authority(Principal::Runtime).await.unwrap();
    let recovered = service.published().unwrap().1;
    assert_eq!(recovered.tickets[&work].state, WorkState::Submitted);
    assert_eq!(recovered.assignments.len(), 1);
    drop(app);
    state.shutdown().await;
}

async fn restore_scan_handoff(
    root: &std::path::Path,
    project: &ProjectId,
    handoff: Value,
    outcome: &'static str,
) {
    use fs2::FileExt;
    let directory = root.join("orchestration");
    let project = project.clone();
    tokio::task::spawn_blocking(move || {
        let lock = std::fs::OpenOptions::new()
            .write(true)
            .open(directory.join("project-scan-v1.lock"))
            .unwrap();
        FileExt::lock_exclusive(&lock).unwrap();
        let target = directory.join("project-scan-v1.json");
        let mut file: Value = serde_json::from_slice(&std::fs::read(&target).unwrap()).unwrap();
        let entry = &mut file["projects"][project.as_str()];
        entry["handoff"] = handoff;
        entry["outcome"] = json!(outcome);
        entry["last_dispatch"] = Value::Null;
        entry["next_at"] = json!(chrono::Utc::now());
        let staged = tempfile::NamedTempFile::new_in(&directory).unwrap();
        serde_json::to_writer(staged.as_file(), &file).unwrap();
        staged.persist(target).unwrap();
    })
    .await
    .unwrap();
}
