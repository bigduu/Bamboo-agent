//! Real CLI Host with native Child and explicit subprocess routes, driven by a fixture provider.

use super::listener_discovery::ListenerDiscovery;
use actix_web::{web, App, HttpResponse, HttpServer};
use bamboo_agent_core::{storage::Storage, AgentEvent};
use bamboo_domain::{
    Role, Session, SessionInboxLimits, SessionInboxPort, DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
};
use bamboo_storage::{FileSessionInbox, SessionStoreV2};
use serde_json::{json, Value};
use std::{
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Stdio},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Mutex, OnceLock,
    },
    time::Duration,
};

const TASK: &str = "  Inspect the compact-marker.txt file with Glob 🪷\n\nKeep this complete task, including the trailing spaces.  ";
const CORRECTION: &str = "  Keep the same logical Child; report COMPACT_CORRECTION_DONE.  ";
const CHILD_EVENT_DEADLINE: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, Default)]
struct ChildEventProgress {
    child_id: Option<String>,
    open_attempts: u8,
    first_open_error: Option<String>,
    status: Option<u16>,
    completed: bool,
    failure: Option<String>,
}

struct Probe {
    data: PathBuf,
    workspace: PathBuf,
    role: Option<&'static str>,
    fast_grandchild: bool,
    subprocess: bool,
    root_calls: AtomicUsize,
    child_calls: AtomicUsize,
    followup_in_flight: tokio::sync::watch::Sender<bool>,
    wait_deadline: OnceLock<tokio::time::Instant>,
    parent_observed_independent_result: AtomicBool,
    release_followup: tokio::sync::watch::Sender<bool>,
    host_api: OnceLock<(reqwest::Client, String)>,
    child_events: Mutex<ChildEventProgress>,
    grandchild_parent: Mutex<Option<String>>,
    requests: Mutex<Vec<Value>>,
}
// The Host publishes SubAgentCompleted after releasing the previous Router
// owner. A terminal Session checkpoint can be visible before that release.
async fn await_child_completion(probe: &Probe, target: &str) -> Result<(), String> {
    let (client, base) = probe.host_api.get().unwrap();
    let request = || {
        client
            .get(format!("{base}/sessions/compact-root/events"))
            .timeout(CHILD_EVENT_DEADLINE)
            .send()
    };
    {
        let mut progress = probe.child_events.lock().unwrap();
        progress.child_id = Some(target.to_owned());
        progress.open_attempts = 1;
    }
    let opened = match request().await {
        Err(error) if error.is_request() && !error.is_timeout() => {
            // The Host replays cached Child completion on a new subscription.
            // Repeat only the read-only open when no HTTP response arrived.
            {
                let mut progress = probe.child_events.lock().unwrap();
                progress.first_open_error = Some(format!("{error:?}"));
                progress.open_attempts = 2;
            }
            request().await
        }
        result => result,
    }
    .map_err(|error| format!("open Root event stream: {error:?}"))?;
    probe.child_events.lock().unwrap().status = Some(opened.status().as_u16());
    let mut stream = opened
        .error_for_status()
        .map_err(|error| format!("Root event stream status: {error}"))?;
    if !stream
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("text/event-stream"))
    {
        return Err("Root event response was not an event stream".into());
    }
    let mut pending = Vec::new();
    while let Some(chunk) = stream
        .chunk()
        .await
        .map_err(|error| format!("read Root event stream: {error:?}"))?
    {
        pending.extend_from_slice(&chunk);
        while let Some(end) = pending.iter().position(|&byte| byte == b'\n') {
            let line: Vec<_> = pending.drain(..=end).collect();
            let Some(data) = line.strip_prefix(b"data: ") else {
                continue;
            };
            if let Ok(AgentEvent::SubAgentCompleted {
                child_session_id,
                status,
                ..
            }) = serde_json::from_slice(data)
            {
                if child_session_id == target && status == "completed" {
                    probe.child_events.lock().unwrap().completed = true;
                    return Ok(());
                }
            }
        }
    }
    Err(format!(
        "Host event stream ended before Child {target} completed"
    ))
}

async fn drop_first_root_event_open(host: SocketAddr) -> String {
    use tokio::io::AsyncBufReadExt;

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    actix_web::rt::spawn(async move {
        let (connection, _) = listener.accept().await.unwrap();
        let mut request = tokio::io::BufReader::new(connection).lines();
        assert_eq!(
            request.next_line().await.unwrap().as_deref(),
            Some("GET /api/v1/sessions/compact-root/events HTTP/1.1"),
        );
        while !request
            .next_line()
            .await
            .unwrap()
            .expect("complete event request headers")
            .is_empty()
        {}
        drop(request);

        // Forward the second connection to the real Host, including its SSE body.
        let (mut subscription, _) = listener.accept().await.unwrap();
        let mut host_connection = tokio::net::TcpStream::connect(host).await.unwrap();
        let _ = tokio::io::copy_bidirectional(&mut subscription, &mut host_connection).await;
    });
    format!("http://{address}/api/v1")
}

fn session_checkpoint(session: &Session) -> Value {
    let messages: Vec<_> = session
        .messages
        .iter()
        .rev()
        .take(5)
        .map(|message| {
            let tool_calls: Vec<_> = message
                .tool_calls
                .as_deref()
                .unwrap_or_default()
                .iter()
                .map(|call| call.id.as_str())
                .collect();
            json!({"id":message.id, "role":message.role, "tool_calls":tool_calls,
                "tool_call_id":message.tool_call_id, "tool_success":message.tool_success})
        })
        .collect();
    let wait = session
        .agent_runtime_state
        .as_ref()
        .and_then(|runtime| runtime.waiting_for_children.as_ref());
    json!({"id":session.id, "status":session.last_run_status(), "error":session.last_run_error(), "wait":wait,
        "message_count":session.messages.len(), "recent_messages":messages})
}

async fn compact_wait_diagnostics(probe: &Probe) -> String {
    let events = probe.child_events.lock().unwrap().clone();
    let checkpoints = tokio::time::timeout(Duration::from_secs(2), async {
        let disk = SessionStoreV2::new(probe.data.clone()).await?;
        let root = disk.load_session("compact-root").await?;
        let child = match events.child_id.as_deref() {
            Some(id) => disk.load_session(id).await?,
            None => None,
        };
        Ok::<_, std::io::Error>(json!({"root":root.as_ref().map(session_checkpoint),
            "child":child.as_ref().map(session_checkpoint)}))
    })
    .await;
    let log = std::fs::read_to_string(probe.data.join("host.log")).unwrap_or_default();
    let tail: String = log
        .chars()
        .rev()
        .take(2048)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("role={:?}, fast_grandchild={}, root_requests={}, child_requests={}, followup_in_flight={}, independent_result={}\nRoot event stream={events:?}\ncommitted checkpoints={checkpoints:?}\nHost tail={tail}",
        probe.role, probe.fast_grandchild, probe.root_calls.load(Ordering::SeqCst),
        probe.child_calls.load(Ordering::SeqCst), *probe.followup_in_flight.borrow(),
        probe.parent_observed_independent_result.load(Ordering::SeqCst))
}

fn call(id: &str, name: &str, args: Value) -> (Value, &'static str) {
    (
        json!({"tool_calls":[{"index":0,"id":id,"type":"function","function":{
        "name":name,"arguments":args.to_string()}}]}),
        "tool_calls",
    )
}
fn tool_content(body: &Value, id: &str) -> String {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "tool" && message["tool_call_id"] == id)
        .and_then(|message| message["content"].as_str())
        .unwrap()
        .into()
}
fn logical_child(body: &Value) -> String {
    let content = tool_content(body, "compact-create");
    let result: Value = serde_json::from_str(&content).unwrap_or_else(|error| {
        let preview: String = content.chars().take(512).collect();
        panic!("compact-create did not return JSON: {error}; actual tool result: {preview}");
    });
    result["actor_id"].as_str().unwrap().into()
}
fn logical_grandchild(body: &Value) -> String {
    let content = tool_content(body, "grandchild-create");
    let result: Value = serde_json::from_str(&content).unwrap_or_else(|error| {
        panic!("grandchild create did not return JSON: {error}; {content}")
    });
    result["child_session_id"].as_str().unwrap().into()
}
fn nested_answer() -> String {
    let mut text = String::from("GRANDCHILD_DONE 🪷\n");
    // Escaping in both the projection and the ToolResult must be lossless.
    text.push_str(&"quoted \"abc\" \\ 中文\n".repeat(48));
    text.push_str(&"x".repeat(20 * 1024 - text.len() - 4));
    text.push_str(" END");
    text
}

async fn wait_for_followup(
    accepted: &tokio::sync::watch::Sender<bool>,
    deadline: tokio::time::Instant,
) -> Result<(), tokio::time::error::Elapsed> {
    // Acceptance can precede the independent result. Subscribe to the
    // retained value so either order works without polling the provider.
    let mut state = accepted.subscribe();
    tokio::time::timeout_at(deadline, state.wait_for(|ready| *ready))
        .await?
        .expect("the fixture retains the acceptance sender");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn followup_acceptance_uses_the_remaining_checkpoint_budget() {
    use tokio::time::{sleep, Instant};

    let (accepted, _) = tokio::sync::watch::channel(false);
    let deadline = Instant::now() + Duration::from_secs(90);
    let (ready, ()) = tokio::join!(wait_for_followup(&accepted, deadline), async {
        sleep(Duration::from_secs(27)).await;
        accepted.send_replace(true);
    });
    ready.unwrap();
    // A later observer must also see the already accepted correction.
    wait_for_followup(&accepted, deadline).await.unwrap();
    let (missing, _) = tokio::sync::watch::channel(false);
    assert!(wait_for_followup(&missing, deadline).await.is_err());
    assert!(Instant::now() >= deadline);
    assert!(Instant::now() < deadline + Duration::from_secs(1));
}

async fn response(body: web::Json<Value>, probe: web::Data<Probe>) -> HttpResponse {
    let body = body.into_inner();
    probe.requests.lock().unwrap().push(body.clone());
    let is_grandchild = body["messages"].as_array().is_some_and(|messages| {
        messages.iter().any(|message| {
            message["role"] == "user"
                && message["content"].as_str().is_some_and(|content| {
                    content.contains("Sub-session title: Nested running Grandchild")
                        || content.contains("Return the nested recovery fixture")
                })
        })
    });
    let (delta, finish) = if probe.role.is_none() && is_grandchild {
        let parent_id = probe.grandchild_parent.lock().unwrap().clone().unwrap();
        let suspended = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let disk = SessionStoreV2::for_test(probe.data.clone()).await;
                let parent = disk.expect_session(&parent_id).await;
                let wait_registered = parent
                    .agent_runtime_state
                    .as_ref()
                    .and_then(|state| state.waiting_for_children.as_ref())
                    .is_some();
                if (probe.fast_grandchild && wait_registered)
                    || (!probe.fast_grandchild
                        && parent.last_run_status().as_deref() == Some("suspended"))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        if suspended.is_err() {
            let disk = SessionStoreV2::for_test(probe.data.clone()).await;
            let parent = disk.expect_session(&parent_id).await;
            let grandchildren = disk
                .list_index_entries()
                .await
                .into_iter()
                .filter(|entry| entry.parent_session_id.as_deref() == Some(parent_id.as_str()))
                .map(|entry| (entry.id, entry.last_run_status))
                .collect::<Vec<_>>();
            let log = std::fs::read_to_string(probe.data.join("host.log")).unwrap_or_default();
            panic!("canonical Child did not suspend: status={:?}, error={:?}, wait={:?}, reason={:?}, grandchildren={:?}, log_tail={}",
                parent.last_run_status(), parent.last_run_error(),
                parent.agent_runtime_state.as_ref().and_then(|state| state.waiting_for_children.as_ref()),
                parent.metadata.get("runtime.suspend_reason"),
                grandchildren,
                log.chars().rev().take(3500).collect::<String>().chars().rev().collect::<String>());
        }
        let answer = if probe.subprocess {
            nested_answer()
        } else {
            "GRANDCHILD_DONE".into()
        };
        (json!({"content":answer}), "stop")
    } else if body["model"] == "compact-child" {
        let tool_names = body["tools"]
            .as_array()
            .expect("actual Child provider tools array")
            .iter()
            .map(|tool| {
                tool["function"]["name"]
                    .as_str()
                    .expect("registered Child provider execution name")
            })
            .collect::<std::collections::BTreeSet<_>>();
        if probe.role.is_none() {
            assert!(
                tool_names.contains("SubAgent"),
                "ordinary Child can delegate"
            );
        }
        // This fixture deliberately omits an assignment brief. Even a
        // delegating Worker cannot offer the Root-only field to its children.
        assert!(!tool_names.contains("read_assignment_brief"));
        for tool in body["tools"].as_array().unwrap() {
            if tool["function"]["name"] == "SubAgent" {
                assert!(tool["function"]["parameters"]["properties"]
                    .get("shared_brief")
                    .is_none());
            }
        }
        for physical in ["ask_agent", "deploy_agent", "cluster"] {
            assert!(!tool_names.contains(physical), "Child model saw {physical}");
        }
        let discover_glob = || {
            assert!(tool_names.contains(DISCOVERY_CONTROL_FALLBACK_TOOL_NAME));
            assert!(!tool_names.contains("Glob"));
            call(
                "compact-discover-glob",
                DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                json!({"query":"Glob","limit":1}),
            )
        };
        match (probe.role, probe.child_calls.fetch_add(1, Ordering::SeqCst)) {
            (None, 0) => {
                assert!(!tool_names.contains("Glob"));
                // The isolated Worker has no Root ancestor, so a successful
                // lineage-checked tree page must come from canonical Host storage.
                call("compact-tree", "SubAgent", json!({"intent":"inspect"}))
            }
            (None, 1) => {
                let tree_result = tool_content(&body, "compact-tree");
                let page: Value = serde_json::from_str(&tree_result)
                    .unwrap_or_else(|error| {
                        let log = std::fs::read_to_string(probe.data.join("host.log"))
                            .unwrap_or_default();
                        panic!("Child tree should return canonical Host JSON: {error}; actual={tree_result}; host_log={}",
                            log.chars().rev().take(4000).collect::<String>().chars().rev().collect::<String>())
                    });
                let actor_id = page["actor_id"].as_str().unwrap();
                *probe.grandchild_parent.lock().unwrap() = Some(actor_id.to_string());
                let nodes = page["nodes"].as_array().unwrap();
                assert!(nodes.iter().any(|node| node["actor_id"] == actor_id));
                assert!(!nodes.iter().any(|node| node["actor_id"] == "foreign-child"));
                let canonical = SessionStoreV2::for_test(probe.data.clone())
                    .await
                    .expect_session(actor_id)
                    .await;
                assert_eq!(canonical.parent_session_id.as_deref(), Some("compact-root"));
                call(
                    "grandchild-create",
                    "SubAgent",
                    json!({
                        "action":"create", "title":"Nested canonical draft",
                        "responsibility":"Keep a bounded draft under the active Child",
                        "prompt":"Nested draft from the real Child",
                        "auto_run":false
                    }),
                )
            }
            (None, 2) => {
                let grandchild_id = logical_grandchild(&body);
                let page: Value =
                    serde_json::from_str(&tool_content(&body, "compact-tree")).unwrap();
                let parent_id = page["actor_id"].as_str().unwrap();
                let canonical = SessionStoreV2::for_test(probe.data.clone())
                    .await
                    .expect_session(&grandchild_id)
                    .await;
                assert_eq!(canonical.parent_session_id.as_deref(), Some(parent_id));
                assert_eq!(canonical.root_session_id, "compact-root");
                call(
                    "grandchild-message",
                    "SubAgent",
                    json!({
                        "action":"send_message", "child_session_id":grandchild_id,
                        "message":"Correct this bounded draft in place", "auto_run":false
                    }),
                )
            }
            (None, 3) => {
                let grandchild_id = logical_grandchild(&body);
                let canonical = SessionStoreV2::for_test(probe.data.clone())
                    .await
                    .expect_session(&grandchild_id)
                    .await;
                assert!(canonical.messages.iter().any(|message| message
                    .content
                    .contains("Correct this bounded draft in place")));
                call(
                    "grandchild-get",
                    "SubAgent",
                    json!({
                        "action":"get", "child_session_id":grandchild_id,
                    }),
                )
            }
            (None, 4) => {
                let grandchild_id = logical_grandchild(&body);
                let overview: Value =
                    serde_json::from_str(&tool_content(&body, "grandchild-get")).unwrap();
                assert_eq!(overview["child_session_id"], grandchild_id);
                call(
                    "grandchild-cancel",
                    "SubAgent",
                    json!({
                        "action":"cancel", "child_session_id":grandchild_id,
                    }),
                )
            }
            (None, 5) => {
                let grandchild_id = logical_grandchild(&body);
                let canonical = SessionStoreV2::for_test(probe.data.clone())
                    .await
                    .expect_session(&grandchild_id)
                    .await;
                assert_eq!(canonical.last_run_status().as_deref(), Some("cancelled"));
                discover_glob()
            }
            (Some(_), 0) => discover_glob(),
            (None, 6) | (Some(_), 1) => {
                assert!(tool_names.contains("Glob"));
                call(
                    "compact-glob",
                    "Glob",
                    json!({"pattern":"compact-marker.txt","limit":1}),
                )
            }
            (None, 7) => {
                assert!(tool_content(&body, "compact-glob")
                    .contains(probe.workspace.join("compact-marker.txt").to_str().unwrap()));
                let mut create = json!({
                    "action":"create", "title":"Nested running Grandchild",
                    "responsibility":"Return one bounded result to the direct Child",
                    "prompt":"Nested running Grandchild", "auto_run":true
                });
                if probe.subprocess {
                    create["context_packet"] = json!({
                        "version":1, "objective":"Return the nested recovery fixture",
                        "acceptance":["Return a plain-text answer"], "constraints":[],
                        "non_goals":[], "necessary_user_instructions":[], "recorded_decisions":[]
                    });
                }
                call("grandchild-auto-create", "SubAgent", create)
            }
            (None, 8) => {
                let created: Value =
                    serde_json::from_str(&tool_content(&body, "grandchild-auto-create")).unwrap();
                assert!(created["child_session_id"].as_str().is_some());
                if probe.fast_grandchild {
                    call(
                        "grandchild-fast-wait",
                        "SubAgent",
                        json!({
                            "action":"wait", "child_session_ids":[created["child_session_id"]]
                        }),
                    )
                } else {
                    (json!({"content":"CHILD_AWAITING_GRANDCHILD"}), "stop")
                }
            }
            (None, 9) if probe.subprocess => {
                let projection: Value = body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|m| m["role"] == "user")
                    .find_map(|m| {
                        let (_, value) =
                            m["content"].as_str()?.split_once("Child typed result:\n")?;
                        serde_json::from_str(value.lines().next()?).ok()
                    })
                    .expect("Worker received the nested Child result projection");
                assert_eq!(projection["truncated"], true);
                assert_eq!(projection["total_bytes"], 20 * 1024);
                assert!(projection["head"]
                    .as_str()
                    .unwrap()
                    .starts_with("GRANDCHILD_DONE"));
                call(
                    "grandchild-recover",
                    "SubAgent",
                    projection["inspect"].clone(),
                )
            }
            (None, 10) if probe.subprocess => (json!({"content":"COMPACT_CHILD_EVIDENCE"}), "stop"),
            (None, 9) => {
                assert!(
                    body.to_string().contains("GRANDCHILD_DONE"),
                    "resumed Child must receive canonical Grandchild outcome; messages={:?}",
                    body["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|message| {
                            (
                                message["role"].as_str().unwrap_or(""),
                                message["content"]
                                    .as_str()
                                    .unwrap_or("")
                                    .chars()
                                    .take(300)
                                    .collect::<String>(),
                            )
                        })
                        .collect::<Vec<_>>()
                );
                (json!({"content":"COMPACT_CHILD_EVIDENCE"}), "stop")
            }
            (Some(_), 2) => {
                assert!(tool_content(&body, "compact-glob")
                    .contains(probe.workspace.join("compact-marker.txt").to_str().unwrap()));
                (json!({"content":"COMPACT_CHILD_EVIDENCE"}), "stop")
            }
            _ => {
                assert!(body.to_string().contains(CORRECTION));
                let mut release = probe.release_followup.subscribe();
                probe.followup_in_flight.send_replace(true);
                release.wait_for(|released| *released).await.unwrap();
                (json!({"content":"COMPACT_CORRECTION_DONE"}), "stop")
            }
        }
    } else if body["model"] == "compact-root" && body["tools"].to_string().contains("SubAgent") {
        if probe.child_events.lock().unwrap().failure.is_some() {
            return HttpResponse::ServiceUnavailable().finish();
        }
        match probe.root_calls.fetch_add(1, Ordering::SeqCst) {
            0 => {
                let schema = body["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|tool| tool["function"]["name"] == "SubAgent")
                    .unwrap();
                let properties = schema["function"]["parameters"]["properties"]
                    .as_object()
                    .unwrap();
                let expected = [
                    "intent",
                    "max_total_secs",
                    "message",
                    "model",
                    "reasoning_effort",
                    "reply_to",
                    "role",
                    "shared_brief",
                    "target",
                    "until",
                    "write_paths",
                ];
                assert_eq!(
                    properties
                        .keys()
                        .map(String::as_str)
                        .collect::<std::collections::BTreeSet<_>>(),
                    std::collections::BTreeSet::from(expected),
                );
                let brief = &properties["shared_brief"];
                assert_eq!(brief["type"], "object");
                assert_eq!(brief["additionalProperties"], false);
                assert_eq!(brief["required"], json!(["title", "text"]));
                assert_eq!(brief["properties"]["title"]["maxLength"], 80);
                assert_eq!(brief["properties"]["text"]["maxLength"], 4096);
                assert_eq!(properties["max_total_secs"]["type"], "integer");
                assert_eq!(properties["until"]["type"], "object");
                assert_eq!(properties["write_paths"]["type"], "array");
                assert_eq!(properties["model"]["type"], "string");
                assert_eq!(properties["reasoning_effort"]["type"], "string");
                let mut args = json!({"message":TASK});
                if let Some(role) = probe.role {
                    args["role"] = json!(role);
                }
                call("compact-create", "SubAgent", args)
            }
            1 => {
                let child_id = logical_child(&body);
                let event = tokio::time::timeout(
                    CHILD_EVENT_DEADLINE,
                    await_child_completion(&probe, &child_id),
                )
                .await
                .unwrap_or_else(|_| Err("Root event observation reached its deadline".into()));
                if let Err(error) = event {
                    probe.child_events.lock().unwrap().failure = Some(error);
                    return HttpResponse::ServiceUnavailable().finish();
                }
                call(
                    "compact-result",
                    "SubAgent",
                    json!({"intent":"inspect","target":child_id,"message":"result"}),
                )
            }
            2 => {
                let result: Value =
                    serde_json::from_str(&tool_content(&body, "compact-result")).unwrap();
                if result["text"] != "COMPACT_CHILD_EVIDENCE" {
                    let child_id = logical_child(&body);
                    let child = SessionStoreV2::for_test(probe.data.clone())
                        .await
                        .expect_session(&child_id)
                        .await;
                    eprintln!(
                        "root inspect mismatch: status={:?}, messages={:?}",
                        child.last_run_status(),
                        child
                            .messages
                            .iter()
                            .rev()
                            .take(6)
                            .map(|message| (
                                format!("{:?}", message.role),
                                message.content.chars().take(150).collect::<String>()
                            ))
                            .collect::<Vec<_>>()
                    );
                    let log =
                        std::fs::read_to_string(probe.data.join("host.log")).unwrap_or_default();
                    eprintln!(
                        "fixture host log tail: {}",
                        log.chars()
                            .rev()
                            .take(3500)
                            .collect::<String>()
                            .chars()
                            .rev()
                            .collect::<String>()
                    );
                }
                assert_eq!(result["text"], "COMPACT_CHILD_EVIDENCE");
                call(
                    "compact-correct",
                    "SubAgent",
                    json!({"target":logical_child(&body),"message":CORRECTION}),
                )
            }
            3 => {
                let receipt: Value = serde_json::from_str(&tool_content(&body, "compact-correct"))
                    .expect("the idle Child follow-up returns a delivery receipt");
                assert_eq!(receipt["actor_id"], logical_child(&body));
                assert_eq!(receipt["observed_status"], "queued");
                assert!(receipt["delivery_message_id"].as_str().is_some());
                call(
                    "compact-parent-models",
                    "SubAgent",
                    json!({"intent":"inspect","message":"models"}),
                )
            }
            4 => {
                let result: Value =
                    serde_json::from_str(&tool_content(&body, "compact-parent-models")).unwrap();
                assert!(result["providers"].is_array());
                probe
                    .parent_observed_independent_result
                    .store(true, Ordering::SeqCst);
                wait_for_followup(
                    &probe.followup_in_flight,
                    *probe.wait_deadline.get().unwrap(),
                )
                .await
                .expect("the Child accepts the follow-up before the explicit wait");
                call(
                    "compact-followup-wait",
                    "SubAgent",
                    json!({"intent":"wait","target":logical_child(&body)}),
                )
            }
            5 => call(
                "compact-foreign",
                "SubAgent",
                json!({"intent":"inspect","target":"foreign-child"}),
            ),
            _ => {
                let denial = tool_content(&body, "compact-foreign");
                assert!(
                    denial.contains(
                        "SubAgent overview inspection failed during the read access check"
                    ),
                    "{denial}"
                );
                assert!(
                    !denial.contains("foreign-child")
                        && !denial.contains("Inspect the current child"),
                    "{denial}"
                );
                (json!({"content":"COMPACT_ROOT_DONE"}), "stop")
            }
        }
    } else {
        (json!({"content":"bounded auxiliary response"}), "stop")
    };
    let event = json!({"id":"compact-response","object":"chat.completion.chunk",
        "choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .body(format!("data: {event}\n\ndata: [DONE]\n\n"))
}
struct Host(Child);
impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn start(data: &Path) -> Host {
    let log = std::fs::File::create(data.join("host.log")).unwrap();
    Host(
        crate::actor_host::serve(data, 0)
            .args(["--workers", crate::HOST_HTTP_WORKERS])
            .env("HOME", data.join("home"))
            .env_remove("RUST_MIN_STACK")
            .env("RUST_LOG", "warn,bamboo_server::server::entrypoints=info")
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    )
}

#[test]
fn compact_root_creates_inspects_and_corrects_one_actual_child() {
    // Only the debug provider fixture thread is larger. Actual serve/worker
    // processes use their default native stack and the same compiled artifact.
    std::thread::Builder::new()
        .name("compact-provider-fixture".into())
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            actix_web::rt::System::new().block_on(async {
                for (role, fast_grandchild) in
                    [(None, false), (None, true), (Some("explorer"), false)]
                {
                    fixture(role, fast_grandchild, false).await;
                }
            })
        })
        .unwrap()
        .join()
        .unwrap();
}
#[test]
fn subprocess_worker_recovers_nested_full_result() {
    std::thread::Builder::new()
        .name("nested-recovery-provider".into())
        .stack_size(32 * 1024 * 1024)
        .spawn(|| actix_web::rt::System::new().block_on(fixture(None, true, true)))
        .unwrap()
        .join()
        .unwrap();
}

async fn fixture(role: Option<&'static str>, fast_grandchild: bool, subprocess: bool) {
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().canonicalize().unwrap();
    let workspace = data.join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::write(
        workspace.join("compact-marker.txt"),
        "real native tool evidence",
    )
    .unwrap();
    let disk = SessionStoreV2::for_test(data.clone()).await;
    let foreign = Session::new("foreign-root", "compact-root");
    disk.save_session(&foreign).await.unwrap();
    let foreign_child =
        Session::new_child("foreign-child", foreign.id, "compact-child", "Not owned");
    disk.save_session(&foreign_child).await.unwrap();
    let (release_followup, _) = tokio::sync::watch::channel(false);
    let probe = web::Data::new(Probe {
        data: data.clone(),
        workspace: workspace.clone(),
        role,
        fast_grandchild,
        subprocess,
        root_calls: AtomicUsize::new(0),
        child_calls: AtomicUsize::new(0),
        followup_in_flight: tokio::sync::watch::channel(false).0,
        wait_deadline: OnceLock::new(),
        parent_observed_independent_result: AtomicBool::new(false),
        release_followup,
        host_api: OnceLock::new(),
        child_events: Mutex::default(),
        grandchild_parent: Mutex::new(None),
        requests: Mutex::new(vec![]),
    });
    let provider_probe = probe.clone();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(provider_probe.clone())
            .route("/v1/chat/completions", web::post().to(response))
            .route(
                "/v1/models",
                web::get().to(|| async {
                    HttpResponse::Ok()
                        .json(json!({"data":[{"id":"compact-root"},{"id":"compact-child"}]}))
                }),
            )
    })
    .workers(1)
    .bind(("127.0.0.1", 0))
    .unwrap();
    let url = format!("http://{}/v1", server.addrs()[0]);
    let running = server.run();
    let provider_handle = running.handle();
    actix_web::rt::spawn(running);
    let mut config = json!({"provider":"openai","features":{"provider_model_ref":true},
        "providers":{"openai":{"api_key":"fixture-key","base_url":url,"model":"compact-root"}},
        "defaults":{"chat":{"provider":"openai","model":"compact-root"},
            "subagent_models":{"worker":{"provider":"openai","model":"compact-child"},
                "explorer":{"provider":"openai","model":"compact-child"}}},
        "subagents":{"runtime":"actor","executor":"bamboo_runtime","max_concurrent":1}});
    if subprocess {
        config["subagents"]["worker_bin"] = json!(env!("CARGO_BIN_EXE_bamboo"));
        config["subagents"]["worker_args"] = json!(["subagent-worker"]);
    }
    std::fs::write(
        data.join("config.json"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    // Keep a competing listener alive across startup. The Host chooses its own
    // port when it binds, and its current log identifies the endpoint to probe.
    let competitor = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let mut host = start(&data);
    let client = reqwest::Client::builder()
        .no_proxy()
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    let log = data.join("host.log");
    let mut listener = ListenerDiscovery::new(0);
    let address = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            assert!(
                host.0.try_wait().unwrap().is_none(),
                "{}",
                std::fs::read_to_string(&log).unwrap()
            );
            if let Some(address) = listener.read(&log).expect("read current Host listener") {
                if client
                    .get(format!("http://{address}/api/v1/health"))
                    .send()
                    .await
                    .is_ok_and(|response| response.status().is_success())
                {
                    assert!(
                        host.0.try_wait().unwrap().is_none(),
                        "Host exited during health"
                    );
                    break address;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("compact Host must announce its listener and become healthy");
    assert_ne!(address, competitor.local_addr().unwrap());
    assert_eq!(
        TcpListener::bind(address)
            .expect_err("Host still owns its listener")
            .kind(),
        std::io::ErrorKind::AddrInUse
    );
    drop(competitor);
    let base = format!("http://{address}/api/v1");
    // One variant exercises a pre-header disconnect. The other variants
    // subscribe directly, and all completions come from the actual Host.
    let drop_initial_events = role.is_none() && !fast_grandchild;
    let events_base = if drop_initial_events {
        drop_first_root_event_open(address).await
    } else {
        base.clone()
    };
    assert!(probe.host_api.set((client.clone(), events_base)).is_ok());
    // The mock provider and the checkpoint observer share the same budget.
    // Start it before dispatch so even an immediate provider call sees it.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    probe.wait_deadline.set(deadline).unwrap();
    let created = client.post(format!("{base}/chat")).json(&json!({"session_id":"compact-root",
        "message":"Delegate the complete task and correct the same child", "model":"compact-root", "provider":"openai",
        "model_ref":{"provider":"openai","model":"compact-root"},"thinking_mode":"ultra",
        "permission_mode":"bypass","workspace_path":workspace})).send().await.unwrap();
    assert!(
        created.status().is_success(),
        "{}",
        created.text().await.unwrap()
    );
    let explicit_wait = tokio::time::timeout_at(deadline, async {
        loop {
            if probe.child_events.lock().unwrap().failure.is_some() {
                return false;
            }
            let disk = SessionStoreV2::for_test(data.clone()).await;
            let parent = disk.load_session("compact-root").await.unwrap();
            if let Some(wait) = parent
                .and_then(|session| session.agent_runtime_state)
                .and_then(|state| state.waiting_for_children)
            {
                assert_ne!(
                    wait.registered_by_tool_call_id.as_deref(),
                    Some("compact-correct"),
                    "chat to an idle Child armed an implicit wait for a held provider response"
                );
                if wait.registered_by_tool_call_id.as_deref() == Some("compact-followup-wait")
                    && *probe.followup_in_flight.borrow()
                {
                    assert!(probe
                        .parent_observed_independent_result
                        .load(Ordering::SeqCst));
                    assert_eq!(wait.child_session_ids.len(), 1);
                    let child_id = &wait.child_session_ids[0];
                    assert_eq!(
                        probe.child_events.lock().unwrap().child_id.as_ref(),
                        Some(child_id)
                    );
                    let child = disk.expect_session(child_id).await;
                    assert_eq!(child.parent_session_id.as_deref(), Some("compact-root"));
                    assert!(!child.messages.iter().any(|message| {
                        message.role == Role::Assistant
                            && message.content == "COMPACT_CORRECTION_DONE"
                    }));
                    return true;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    if !matches!(explicit_wait, Ok(true)) {
        panic!("parent should finish independent work, then explicitly wait for the held Child ({explicit_wait:?})\n{}", compact_wait_diagnostics(&probe).await);
    }
    if drop_initial_events {
        let events = probe.child_events.lock().unwrap();
        assert_eq!(events.open_attempts, 2);
        assert!(events.first_open_error.is_some(), "{events:?}");
        assert_eq!(events.status, Some(200));
        assert!(events.completed);
    }
    probe.release_followup.send_replace(true);
    let parent = bamboo_infrastructure::test_support::within_secs(90, async {
        loop {
            assert!(
                host.0.try_wait().unwrap().is_none(),
                "{}",
                std::fs::read_to_string(data.join("host.log")).unwrap()
            );
            let disk = SessionStoreV2::for_test(data.clone()).await;
            let parent = disk.expect_session("compact-root").await;
            if parent
                .messages
                .iter()
                .any(|m| m.content.contains("COMPACT_ROOT_DONE"))
            {
                break parent;
            }
            assert_ne!(
                parent.last_run_status().as_deref(),
                Some("error"),
                "{:?}",
                parent.last_run_error()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let cold = SessionStoreV2::for_test(data.clone()).await;
    let entries: Vec<_> = cold
        .list_index_entries()
        .await
        .into_iter()
        .filter(|e| e.parent_session_id.as_deref() == Some("compact-root"))
        .collect();
    assert_eq!(entries.len(), 1);
    let corrected = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let child = cold.expect_session(&entries[0].id).await;
            if child.messages.iter().any(|message| {
                message.role == Role::Assistant && message.content == "COMPACT_CORRECTION_DONE"
            }) {
                break child;
            }
            assert_ne!(
                child.last_run_status().as_deref(),
                Some("error"),
                "Child correction failed: {:?}",
                child.last_run_error()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let child = if let Ok(child) = corrected {
        child
    } else {
        let child = cold.expect_session(&entries[0].id).await;
        panic!("Child correction did not finish: role={role:?}, fast={fast_grandchild}, status={:?}, error={:?}, messages={:?}",
            child.last_run_status(), child.last_run_error(),
            child.messages.iter().rev().take(5).map(|message|
                (format!("{:?}", message.role), message.content.chars().take(180).collect::<String>())
            ).collect::<Vec<_>>());
    };
    assert_eq!(child.metadata["assignment_prompt"], TASK);
    let opening = child
        .messages
        .iter()
        .find(|m| m.role == Role::User)
        .unwrap();
    assert_eq!(opening.content.matches("compact-marker.txt").count(), 1);
    let system = &child.metadata["base_system_prompt"];
    assert_eq!(system.matches("subagent-chat.v2").count(), 1);
    assert_eq!(system.contains("SubAgent.create"), role.is_none());
    if let Some(role) = role {
        let binding: Value =
            serde_json::from_str(&child.metadata["child.named_profile.v1"]).unwrap();
        assert_eq!(binding["name"], role);
        assert!(!child.agent_runtime_state.as_ref().unwrap().read_only);
        assert_eq!(
            binding["tools"],
            json!(["exec_command", "write_stdin", "Glob", "Read", "ViewImage"])
        );
        assert!(child.messages[0]
            .content
            .contains("Selected child role: explorer"));
    } else {
        assert_eq!(child.metadata["subagent_type"], "worker");
        assert!(!child.metadata.contains_key("child.named_profile.v1"));
    }
    assert!(child
        .messages
        .iter()
        .any(|m| m.role == Role::User && m.content.contains(CORRECTION)));
    assert!(child
        .messages
        .iter()
        .any(|m| m.role == Role::Assistant && m.content == "COMPACT_CORRECTION_DONE"));
    assert_eq!(child.last_run_status().as_deref(), Some("completed"));
    let inbox = FileSessionInbox::new(
        SessionStoreV2::shared_for_test(data.clone()).await,
        SessionInboxLimits::default(),
    );
    let inbox_state = inbox.inspect(&child.id).await.unwrap();
    assert_eq!((inbox_state.pending, inbox_state.claimed), (0, 0));
    assert!(probe.child_calls.load(Ordering::SeqCst) >= 4);
    let requests = probe.requests.lock().unwrap().clone();
    if subprocess {
        assert!(!child.metadata.contains_key("runtime.local_task.state"));
        let response = requests
            .iter()
            .filter(|r| r["model"] == "compact-child")
            .flat_map(|r| r["messages"].as_array().unwrap())
            .find(|m| m["role"] == "tool" && m["tool_call_id"] == "grandchild-recover")
            .expect("Worker forwarded the supplied inspect cursor");
        let wire = response["content"].as_str().unwrap();
        let full: Value = serde_json::from_str(wire).unwrap_or_else(|err| {
            panic!("expected intact recovery JSON: {err}, got {:.240}", wire)
        });
        assert_eq!(full["view"], "full_result");
        assert_eq!(full["available"], true, "{full}");
        assert_eq!(full["truncated"], false);
        assert_eq!(
            full["text"].as_str().unwrap().as_bytes(),
            nested_answer().as_bytes()
        );
    }
    let initial_request = requests
        .iter()
        .find(|r| r["model"] == "compact-child")
        .unwrap();
    let mentions: usize = initial_request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["role"] == "user" || m["role"] == "system")
        .map(|m| {
            m["content"]
                .to_string()
                .matches("compact-marker.txt")
                .count()
        })
        .sum();
    assert_eq!(mentions, 1, "one task across the complete first request");
    let matched = requests
        .iter()
        .filter(|r| r["model"] == "compact-child")
        .any(|r| {
            r["messages"].as_array().unwrap().iter().any(|m| {
                m["content"].as_str().is_some_and(|content| {
                    if role.is_some() {
                        content.matches("<task-brief>").count() == 1
                            && content.matches("</task-brief>").count() == 1
                            && content
                                .split_once("<task-brief>")
                                .and_then(|(_, tail)| tail.split_once("</task-brief>"))
                                .and_then(|(payload, _)| {
                                    serde_json::from_str::<Value>(payload).ok()
                                })
                                .is_some_and(|packet| {
                                    packet["task_brief"] == TASK
                                        && packet["objective"].as_str().is_some_and(|objective| {
                                            !objective.trim().is_empty() && objective != TASK
                                        })
                                })
                    } else {
                        content.contains(TASK)
                    }
                })
            })
        });
    if !matched {
        // Only fixture-authored User bodies, never full requests/config/secrets.
        let mut users: Vec<_> = requests
            .iter()
            .filter(|r| r["model"] == "compact-child")
            .flat_map(|r| r["messages"].as_array().unwrap())
            .filter(|m| m["role"] == "user")
            .map(|m| {
                let shape = if m["content"].is_string() {
                    "string"
                } else {
                    "other"
                };
                let content = m["content"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| m["content"].to_string());
                let task =
                    content.contains("compact-marker.txt") || content.contains("<task-brief>");
                (task, shape, content)
            })
            .collect();
        users.sort_by_key(|(task, _, _)| !task);
        const HEADER: &str = "actual compact-child User wire (bounded): ";
        let mut diagnostic = String::new();
        for (task, shape, content) in users {
            let prefix: String = content.chars().take(if task { 4096 } else { 80 }).collect();
            let line = format!(
                "\nrole=user shape={shape} bytes={} content={prefix}",
                content.len()
            );
            for ch in line.chars() {
                if diagnostic.len() + ch.len_utf8() + HEADER.len() + 1 > 8192 {
                    break;
                }
                diagnostic.push(ch);
            }
        }
        eprintln!("{HEADER}{diagnostic}");
    }
    assert!(
        matched,
        "actual child provider must receive the complete task"
    );
    for message in parent
        .messages
        .iter()
        .filter(|m| m.role == Role::Tool && m.tool_success == Some(true))
    {
        if let Ok(value) = serde_json::from_str::<Value>(&message.content) {
            if value.get("actor_id").is_some() {
                assert_eq!(value["actor_id"], child.id);
                for forbidden in [
                    "runtime_kind",
                    "external_agent_id",
                    "external_protocol",
                    "a2a_context_id",
                    "child_session_id",
                ] {
                    assert!(value.get(forbidden).is_none());
                }
            }
        }
    }
    drop(host);
    provider_handle.stop(false).await;
}
