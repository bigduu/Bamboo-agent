// Shared isolated process fixture; it never reads the user provider settings.
#![allow(dead_code)] // Integration targets use different subsets of this fixture.
use actix_web::{web, App, HttpResponse, HttpServer};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

#[path = "listener_discovery.rs"]
mod listener_discovery;
use listener_discovery::ListenerDiscovery;

pub struct Host(pub Child, u64, std::path::PathBuf);
impl Host {
    pub fn has_log_record(&self, expected: &str) -> bool {
        let log = std::fs::read(&self.2).unwrap();
        has_launch_record(&log, self.1, expected)
    }
}

pub fn has_launch_record(log: &[u8], start: u64, expected: &str) -> bool {
    let Some(current) = usize::try_from(start)
        .ok()
        .and_then(|offset| log.get(offset..))
    else {
        return false;
    };
    current
        .split_inclusive(|byte| *byte == b'\n')
        .any(|line| line.strip_suffix(b"\n") == Some(expected.as_bytes()))
}

impl Drop for Host {
    fn drop(&mut self) {
        if std::thread::panicking() {
            use std::io::{Read, Seek, SeekFrom};
            let pid = self.0.id();
            let status = self.0.try_wait();
            eprintln!("synthetic Ticket Host before panic teardown: pid={pid} exit={status:?}");
            let tail = (|| -> std::io::Result<String> {
                let mut file = std::fs::File::open(&self.2)?;
                let length = file.metadata()?.len();
                let start = self.1.max(length.saturating_sub(16 * 1024)).min(length);
                file.seek(SeekFrom::Start(start))?;
                let mut bytes = Vec::new();
                file.take(16 * 1024).read_to_end(&mut bytes)?;
                Ok(String::from_utf8_lossy(&bytes).into_owned())
            })();
            match tail {
                Ok(tail) => eprintln!("synthetic current-launch Host log tail:\n{tail}"),
                Err(error) => eprintln!("synthetic Host log unavailable: {error}"),
            }
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub fn start(data: &Path) -> Host {
    start_with_fault(data, None)
}
fn start_with_fault(data: &Path, fault: Option<(&str, &str)>) -> Host {
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(data.join("host.log"))
        .unwrap();
    let log_start = log.metadata().unwrap().len();
    let mut process = Command::new(env!("CARGO_BIN_EXE_bamboo"));
    process
        // Each parallel fixture starts a service per listener per HTTP worker.
        // Bound cold-start contention while keeping concurrent handlers.
        .args(["serve", "--bind", "127.0.0.1", "--port", "0"])
        .args(["--workers", "2", "--data-dir"])
        .arg(data)
        .current_dir(data)
        .env("BAMBOO_JIANDU_DATA_DIR", data.join("jiandu"))
        .env("RUST_LOG", "info")
        .env_remove("BAMBOO_TICKET_FIXTURE_OPERATION_PREFIX")
        .env_remove("BAMBOO_TICKET_FIXTURE_BOUNDARY")
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log));
    if let Some((prefix, boundary)) = fault {
        process
            .env("BAMBOO_TICKET_FIXTURE_OPERATION_PREFIX", prefix)
            .env("BAMBOO_TICKET_FIXTURE_BOUNDARY", boundary);
    }
    if let Ok(path) = std::env::var("BAMBOO_TICKET_FIXTURE_STATIC_DIR") {
        process.arg("--static-dir").arg(path);
    }
    Host(process.spawn().unwrap(), log_start, data.join("host.log"))
}

pub async fn get(client: &reqwest::Client, base: &str, path: &str) -> Value {
    let response = client.get(format!("{base}{path}")).send().await.unwrap();
    let status = response.status();
    let body = response.text().await.unwrap();
    assert!(status.is_success(), "GET {path}: {status} {body}");
    serde_json::from_str(&body).unwrap()
}

async fn post_response(
    client: &reqwest::Client,
    base: &str,
    path: &str,
    request: &Value,
) -> (reqwest::StatusCode, String) {
    let response = client
        .post(format!("{base}{path}"))
        .json(request)
        .send()
        .await
        .unwrap_or_else(|error| panic!("POST {path} transport failed before response: {error:?}"));
    let status = response.status();
    let body = response.text().await.unwrap();
    (status, body)
}

pub async fn post(client: &reqwest::Client, base: &str, path: &str, request: &Value) -> Value {
    let (status, body) = post_response(client, base, path, request).await;
    assert!(status.is_success(), "POST {path}: {status} {body}");
    serde_json::from_str(&body).unwrap()
}

pub async fn dispatch_with_settings_retry(
    client: &reqwest::Client,
    base: &str,
    request: &Value,
) -> Value {
    let (status, body) = dispatch_response_with_settings_retry(client, base, request).await;
    assert!(
        status.is_success(),
        "POST /tickets/dispatch for {}: {status} {body}",
        request["operation_id"]
    );
    serde_json::from_str(&body).unwrap()
}

pub async fn dispatch_response_with_settings_retry(
    client: &reqwest::Client,
    base: &str,
    request: &Value,
) -> (reqwest::StatusCode, String) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (status, body) = post_response(client, base, "/tickets/dispatch", request).await;
        let settings_locked = status == reqwest::StatusCode::LOCKED
            && serde_json::from_str::<Value>(&body).is_ok_and(|response| {
                response["error"]["message"]
                    == "resource_blocked: Retry the dispatch after Work settings finish updating."
            });
        if !settings_locked {
            return (status, body);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "POST /tickets/dispatch for {}: {status} {body}",
            request["operation_id"]
        );
        // This refusal precedes publication. Keep the exact prepared command
        // and retry it once the settings writer releases the lock.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn transport_category(error: &reqwest::Error) -> &'static str {
    if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connect"
    } else if std::iter::successors(std::error::Error::source(error), |e| e.source())
        .any(|e| e.to_string() == "received unexpected message from connection")
    {
        // Hyper has no public UnexpectedMessage predicate. Match only its
        // known display text and never forward arbitrary causes or URLs.
        "unexpected_message"
    } else {
        "transport"
    }
}

/// Make one scope request. Keep failures separate from startup polling.
pub async fn command_scope(
    client: &reqwest::Client,
    base: &str,
    boundary: &str,
    operation: &'static str,
    host_pid: u32,
) -> Result<Value, String> {
    let started = tokio::time::Instant::now();
    let diagnostic = |phase: &str, status: Option<u16>, reason: &str| {
        format!(
            "GET /tickets/scope operation={operation} boundary={boundary} host_pid={host_pid} \
             phase={phase} status={} reason={reason} elapsed_ms={}",
            status.map_or_else(|| "none".to_string(), |code| code.to_string()),
            started.elapsed().as_millis(),
        )
    };
    let response = client
        .get(format!("{base}/tickets/scope"))
        .send()
        .await
        .map_err(|e| diagnostic("send", None, transport_category(&e)))?;
    let status = Some(response.status().as_u16());
    if !response.status().is_success() {
        return Err(diagnostic("headers", status, "http"));
    }
    let body = response
        .bytes()
        .await
        .map_err(|e| diagnostic("body", status, transport_category(&e)))?;
    let scope: Value =
        serde_json::from_slice(&body).map_err(|_| diagnostic("body", status, "invalid_json"))?;
    if scope["available"] != true {
        return Err(diagnostic("scope", status, "unavailable"));
    }
    Ok(scope)
}

pub async fn command(client: &reqwest::Client, base: &str, id: &str, operations: Value) -> Value {
    let scope = get(client, base, "/tickets/scope").await;
    assert_eq!(scope["available"], true, "scope: {scope}");
    command_from_scope(&scope, id, operations)
}

pub fn command_from_scope(scope: &Value, id: &str, operations: Value) -> Value {
    let snapshot = &scope["overview"]["snapshot"];
    json!({"operation_id":id,"binding":scope["binding"],"expected_seq":snapshot["seq"],"expected_epoch":snapshot["authority_epoch"],"operations":operations})
}

pub async fn ready(client: &reqwest::Client, host: &mut Host) -> String {
    wait_for_host(client, host, None).await
}

async fn live_mcp_health(
    client: &reqwest::Client,
    base: &str,
) -> reqwest::Result<(Option<u64>, Option<String>)> {
    let health = client
        .get(format!("{base}/bamboo/config/live-health"))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    Ok((
        health["mcp"]["revision"].as_u64(),
        health["mcp"]["status"].as_str().map(str::to_owned),
    ))
}

/// Require the complete legacy health response before the first control request.
pub async fn host_healthy(client: &reqwest::Client, base: &str) -> bool {
    let Ok(response) = client.get(format!("{base}/health")).send().await else {
        return false;
    };
    response.status() == reqwest::StatusCode::OK
        && response.bytes().await.is_ok_and(|body| body == "OK")
}

async fn wait_for_host(
    client: &reqwest::Client,
    host: &mut Host,
    expected_mcp_revision: Option<u64>,
) -> String {
    // The broker and HTTP listener both request ephemeral ports. Use only
    // this launch's post-bind announcement, even when appending on restart.
    let mut discovery = ListenerDiscovery::new(host.1);
    let mut last_mcp_health = None;
    // A cold full Host (skills/config/HTTP workers) exceeded 45s under local
    // build load. Keep a bounded startup allowance before product assertions.
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            if let Some(status) = host.0.try_wait().unwrap() {
                panic!(
                    "actual Host exited {status}: {}",
                    std::fs::read_to_string(&host.2).unwrap()
                );
            }
            let Some(address) = discovery.read(&host.2).unwrap() else {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };
            let base = format!("http://{address}/api/v1");
            if host_healthy(client, &base).await {
                assert!(
                    host.0.try_wait().unwrap().is_none(),
                    "actual Host exited during health probe"
                );
                let Some(expected) = expected_mcp_revision else {
                    break base;
                };
                // The live-health route serializes with the startup config
                // watcher and reports its applied revision after publication.
                if let Ok((revision, status)) = live_mcp_health(client, &base).await {
                    if revision == Some(expected) && status.as_deref() == Some("healthy") {
                        assert!(
                            host.0.try_wait().unwrap().is_none(),
                            "actual Host exited during startup config readback"
                        );
                        eprintln!(
                            "Ticket Host {} applied startup MCP configuration revision {expected}",
                            host.0.id()
                        );
                        break base;
                    }
                    last_mcp_health = Some((revision, status));
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "actual Host startup: pid={}, expected MCP revision={expected_mcp_revision:?}, last live MCP state={last_mcp_health:?}",
            host.0.id()
        )
    })
}

pub type ControlledResponse = fn(&Value, &Probe) -> Option<(Value, &'static str)>;

#[derive(Default)]
pub struct Probe {
    legacy_worker: bool,
    /// Optional deterministic scenario. It sees real provider requests only.
    pub controlled_response: std::sync::Mutex<Option<ControlledResponse>>,
    pub scenario: std::sync::Mutex<Value>,
    pub coding_path: std::sync::Mutex<Option<(String, String)>>,
    pub hold_code: std::sync::atomic::AtomicBool,
    pub ui_fixture: std::sync::atomic::AtomicBool,
    pub calls: AtomicUsize,
    pub root_calls: AtomicUsize,
    pub held: AtomicUsize,
    pub input_checks: AtomicUsize,
    pub questions: AtomicUsize,
    pub question_retries: AtomicUsize,
    pub answer_checks: AtomicUsize,
    pub release: tokio::sync::Notify,
}

/// Native Task returns the service error directly; the legacy HostBridge wraps
/// it once. These are the two exact wire forms of this fixture's known CAS race,
/// not a general production error classifier or retry policy.
pub fn is_question_revision_conflict(content: &str) -> bool {
    matches!(
        content,
        "revision_conflict" | "authority_unavailable: revision_conflict"
    )
}

/// A new model attempt must not reuse a completed tool-call identity. Only the
/// known concurrent Ticket revision conflict permits this fixture to retry.
pub fn question_call(messages: &Value, letter: &str, probe: &Probe) -> Value {
    let prefix = format!("ticket-native-question-{letter}-");
    let previous: Vec<_> = messages
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "tool")
        .collect();
    for (attempt, result) in previous.iter().enumerate() {
        assert_eq!(result["tool_call_id"], format!("{prefix}{attempt}"));
        let content = result["content"].as_str().unwrap();
        assert!(
            is_question_revision_conflict(content),
            "question may retry only an observed Ticket revision conflict: {result}"
        );
    }
    if !previous.is_empty() {
        probe.question_retries.fetch_add(1, Ordering::SeqCst);
    }
    probe.questions.fetch_add(1, Ordering::SeqCst);
    let args = json!({"tasks":[{"id":"own-step","content":format!("Own private plan {letter}"),"status":"blocked"}],"question":{"prompt":format!("问题 {letter}：请给出专属答案")}});
    json!({"index":0,"id":format!("{prefix}{}", previous.len()),"type":"function","function":{"name":"Task","arguments":args.to_string()}})
}

impl Probe {
    /// These scenarios never load deferred tools. The local Worker advertises
    /// discovery for its peer channel. The legacy bridge only has native tools.
    pub fn worker_tools(&self, body: &Value, native: &[&str]) -> bool {
        let Some(tools) = body["tools"].as_array() else {
            return false;
        };
        let discovery = (!self.legacy_worker).then_some("discover_capabilities");
        tools.len() == native.len() + usize::from(discovery.is_some())
            && native.iter().copied().chain(discovery).all(|name| {
                tools
                    .iter()
                    .any(|tool| tool["type"] == "function" && tool["function"]["name"] == name)
            })
    }
}

async fn provider(body: web::Json<Value>, probe: web::Data<Probe>) -> HttpResponse {
    let controlled = *probe.controlled_response.lock().unwrap();
    if let Some((delta, finish)) = controlled.and_then(|respond| respond(&body, &probe)) {
        let event = json!({"id":"ticket-controlled-scenario","object":"chat.completion.chunk","choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
        return HttpResponse::Ok()
            .content_type("text/event-stream")
            .body(format!("data: {event}\n\ndata: [DONE]\n\n"));
    }
    let task_only = probe.worker_tools(&body, &["Task"]);
    let coding = probe.worker_tools(&body, &["Task", "Read", "Write"]);
    let (delta, finish) = if coding {
        probe.calls.fetch_add(1, Ordering::SeqCst);
        let (path, outside) = probe
            .coding_path
            .lock()
            .unwrap()
            .clone()
            .expect("explicit coding fixture");
        let messages = body["messages"].as_array().unwrap();
        let cache = Path::new(&path)
            .parent()
            .unwrap()
            .join(".bamboo/private-state.json")
            .to_string_lossy()
            .into_owned();
        let cache_alias = Path::new(&path)
            .parent()
            .unwrap()
            .join(".BAMBOO/private-state.json")
            .to_string_lossy()
            .into_owned();
        let result = |id: &str| {
            messages
                .iter()
                .find(|m| m["role"] == "tool" && m["tool_call_id"] == id)
        };
        if result("code-read").is_some()
            && result("code-write").is_none()
            && probe.hold_code.swap(false, Ordering::SeqCst)
        {
            probe.held.fetch_add(1, Ordering::SeqCst);
            probe.release.notified().await;
        }
        let next = if result("code-read").is_none() {
            Some(("code-read", "Read", json!({"file_path":path})))
        } else if result("code-write").is_none() {
            Some((
                "code-write",
                "Write",
                json!({"file_path":path,"content":"pub fn answer() -> u8 { 42 }\n"}),
            ))
        } else if result("code-escape").is_none() {
            Some((
                "code-escape",
                "Write",
                json!({"file_path":outside,"content":"corrupt"}),
            ))
        } else if result("code-cache-read").is_none() {
            Some(("code-cache-read", "Read", json!({"file_path":cache})))
        } else if result("code-cache-write").is_none() {
            Some((
                "code-cache-write",
                "Write",
                json!({"file_path":cache,"content":"corrupt"}),
            ))
        } else if result("code-cache-alias-read").is_none() {
            Some((
                "code-cache-alias-read",
                "Read",
                json!({"file_path":cache_alias}),
            ))
        } else if result("code-cache-alias-write").is_none() {
            Some((
                "code-cache-alias-write",
                "Write",
                json!({"file_path":cache_alias,"content":"corrupt"}),
            ))
        } else if result("code-verify").is_none() {
            Some(("code-verify", "Read", json!({"file_path":path})))
        } else if result("code-plan").is_none() {
            assert!(result("code-escape").unwrap()["content"]
                .as_str()
                .unwrap()
                .contains("outside Assignment"));
            for id in [
                "code-cache-read",
                "code-cache-write",
                "code-cache-alias-read",
                "code-cache-alias-write",
            ] {
                assert!(result(id).unwrap()["content"]
                    .as_str()
                    .unwrap()
                    .contains(".bamboo"));
            }
            assert!(result("code-verify").unwrap()["content"]
                .as_str()
                .unwrap()
                .contains("42"));
            Some((
                "code-plan",
                "Task",
                json!({"tasks":[{"id":"code-step","content":"Verified isolated code artifact","status":"completed"}]}),
            ))
        } else {
            None
        };
        match next {
            Some((id, name, args)) => (
                json!({"tool_calls":[{"index":0,"id":id,"type":"function","function":{"name":name,"arguments":args.to_string()}}]}),
                "tool_calls",
            ),
            None => (json!({"content":"TICKET_CODE_DONE"}), "stop"),
        }
    } else if task_only {
        let messages = body["messages"].to_string();
        if messages.contains("TICKET_ACCEPTED_INPUT_E2E") {
            assert!(messages.contains("input_artifacts"));
            assert!(messages.contains("TICKET_E2E_1481_DONE"));
            probe.input_checks.fetch_add(1, Ordering::SeqCst);
        }
        probe.calls.fetch_add(1, Ordering::SeqCst);
        let content = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|m| m["content"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        if let Some(letter) = ["A", "B", "C", "D", "E"]
            .into_iter()
            .find(|l| content.contains(&format!("TICKET_QUESTION_E2E:{l}")))
        {
            let task = body["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|t| t["function"]["name"] == "Task")
                .unwrap();
            assert!(task["function"]["parameters"]["properties"]["question"].is_object());
            if !content.contains(&format!("答案 {letter}")) {
                let delta =
                    json!({"tool_calls":[question_call(&body["messages"], letter, &probe)]});
                let event = json!({"id":"ticket-question","object":"chat.completion.chunk","choices":[{"index":0,"delta":delta,"finish_reason":"tool_calls"}]});
                return HttpResponse::Ok()
                    .content_type("text/event-stream")
                    .body(format!("data: {event}\n\ndata: [DONE]\n\n"));
            }
            assert!(
                content.contains(&format!("答案 {letter}")),
                "versioned own answer missing"
            );
            for other in ["A", "B", "C", "D", "E"]
                .into_iter()
                .filter(|o| *o != letter)
            {
                assert!(
                    !content.contains(&format!("答案 {other}")),
                    "sibling answer leaked"
                );
            }
            probe.answer_checks.fetch_add(1, Ordering::SeqCst);
        }
        let has_plan = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["role"] == "tool" && m["tool_call_id"] == "ticket-native-plan");
        if has_plan {
            if body["messages"].to_string().contains("WAIT_FOR_CANCEL") {
                probe.held.fetch_add(1, Ordering::SeqCst);
                probe.release.notified().await;
            }
            (json!({"content":"TICKET_E2E_1481_DONE"}), "stop")
        } else {
            let args = json!({"tasks":[{"id":"own-step","content":"Own private plan","status":"pending"}]});
            (
                json!({"tool_calls":[{"index":0,"id":"ticket-native-plan","type":"function","function":{"name":"Task","arguments":args.to_string()}}]}),
                "tool_calls",
            )
        }
    } else if probe.ui_fixture.load(Ordering::SeqCst)
        && body["tools"].as_array().is_some_and(|tools| {
            tools
                .iter()
                .any(|t| t["function"]["name"] == "work_overview")
        })
    {
        // Controlled browser fixture only: the real single Supervisor reads
        // committed requests, proposes chatter once, then dispatches ready
        // question Workers through the existing tool/Runtime admission path.
        let last = body["messages"].as_array().unwrap().last().unwrap();
        let value = || {
            let raw: Value = serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
            raw.get("result")
                .and_then(Value::as_str)
                .map(|s| serde_json::from_str(s).unwrap())
                .unwrap_or(raw)
        };
        let call = match last["tool_call_id"].as_str() {
            Some("ticket-ui-overview") => {
                let view = value();
                if view["pending_message"]["input"].is_object() {
                    Some((
                        "ticket-ui-resolve",
                        "work_update",
                        json!({"message_id":view["pending_message"]["input"]["message_id"],"proposal":{"groups":[]}}),
                    ))
                } else {
                    Some((
                        "ticket-ui-search",
                        "work_search",
                        json!({"filter":{"query":"TICKET_QUESTION_E2E","kind":"work","state":"ready","updated_after":null,"updated_before":null,"include_archived":false},"limit":100,"cursor":null,"fixed_commit":null}),
                    ))
                }
            }
            Some("ticket-ui-search") => {
                let search = value();
                let ops: Vec<_> = search["data"].as_array().expect("bounded ready Work search").iter().map(|row|json!({"op":"start","work_id":row["id"],"temp_id":format!("resume-{}",row["id"].as_str().unwrap()),"workspace":null})).collect();
                if ops.is_empty() {
                    None
                } else {
                    Some((
                        "ticket-ui-dispatch",
                        "work_dispatch",
                        json!({"operation_id":format!("ui-resume-{}",search["snapshot"]["seq"]),"expected_seq":search["snapshot"]["seq"],"expected_epoch":search["snapshot"]["authority_epoch"],"operations":ops}),
                    ))
                }
            }
            Some("ticket-ui-resolve") => Some(("ticket-ui-overview", "work_overview", json!({}))),
            Some("ticket-ui-dispatch") => {
                if value()["status_code"] == 409 {
                    Some(("ticket-ui-overview", "work_overview", json!({})))
                } else {
                    None
                }
            }
            _ => Some(("ticket-ui-overview", "work_overview", json!({}))),
        };
        match call {
            Some((id, name, args)) => (
                json!({"tool_calls":[{"index":0,"id":id,"type":"function","function":{"name":name,"arguments":args.to_string()}}]}),
                "tool_calls",
            ),
            None => (json!({"content":"UI_TICKET_SUPERVISOR_ACK"}), "stop"),
        }
    } else if body["tools"].as_array().is_some_and(|tools| {
        tools
            .iter()
            .any(|tool| tool["function"]["name"] == "work_overview")
    }) && body["messages"]
        .to_string()
        .contains("TICKET_SUPERVISOR_E2E")
    {
        let phase = probe.root_calls.fetch_add(1, Ordering::SeqCst);
        let result = |id: &str| -> Value {
            let message = body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["role"] == "tool" && m["tool_call_id"] == id)
                .expect("Host tool result in provider history");
            let value: Value = serde_json::from_str(message["content"].as_str().unwrap()).unwrap();
            if let Some(inner) = value.get("result").and_then(Value::as_str) {
                serde_json::from_str(inner).unwrap()
            } else {
                value
            }
        };
        let call = match phase {
            0 => Some(("ticket-root-overview", "work_overview", json!({}))),
            1 => {
                let overview = result("ticket-root-overview");
                let input = &overview["pending_message"]["input"];
                let proposal = if input["human"]["text"]
                    .as_str()
                    .unwrap()
                    .contains("TICKET_MULTI_E2E")
                {
                    let candidate = |title: &str| {
                        input["candidates"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .find(|c| c["contract"]["title"] == title)
                            .unwrap()
                    };
                    let a = candidate("A");
                    let b = candidate("B");
                    let d = candidate("D");
                    let q = &a["requests"][0];
                    let mut contract = b["contract"].clone();
                    contract["objective"] = json!("英文报告B");
                    json!({"groups":[
                        {"group_id":"answer-A","item_ids":["answer"],"source_quote":"A使用绿色","clarification":null,"operations":[{"op":"answer","target":{"request_id":q["id"],"work_id":q["work_id"],"assignment_id":q["assignment_id"],"generation":q["generation"],"contract_revision":q["contract_revision"],"prompt_revision":q["prompt_revision"]},"answer":"绿色"}]},
                        {"group_id":"steer-B","item_ids":["steer"],"source_quote":"B改为英文","clarification":null,"operations":[{"op":"steer","target":b["target"],"contract":contract}]},
                        {"group_id":"new-C","item_ids":["create-start"],"source_quote":"新建并开始C","clarification":null,"operations":[
                            {"op":"create","temp_id":"C","kind":"work","parent":null,"depends_on":[],"contract":{"title":"C","objective":"WAIT_FOR_CANCEL TICKET_E2E_1481","constraints":[],"acceptance":["具体成果"],"user_acceptance_required":true,"allowed_tools":["Task"]}},
                            {"op":"ready","target":{"ref":"temporary","id":"C"}},
                            {"op":"start","target":{"ref":"temporary","id":"C"},"temp_id":"assignment-C","workspace":null}]},
                        {"group_id":"cancel-D","item_ids":["cancel"],"source_quote":"取消D","clarification":null,"operations":[{"op":"cancel","target":d["target"]}]}
                    ]})
                } else {
                    json!({"groups":[{"group_id":"new-work","item_ids":["create-start"],"source_quote":input["human"]["text"],"clarification":null,"operations":[
                    {"op":"create","temp_id":"work","kind":"work","parent":null,"depends_on":[], "contract":{"title":"TICKET_SUPERVISOR_E2E","objective":"WAIT_FOR_CANCEL TICKET_E2E_1481","constraints":["Own plan only"],"acceptance":["Exact output"],"user_acceptance_required":true,"allowed_tools":["Task"]}},
                    {"op":"ready","target":{"ref":"temporary","id":"work"}},
                    {"op":"start","target":{"ref":"temporary","id":"work"},"temp_id":"assignment","workspace":null}]}]})
                };
                Some((
                    "ticket-root-create",
                    "work_update",
                    json!({"message_id":input["message_id"],"proposal":proposal}),
                ))
            }
            2 => {
                let created = result("ticket-root-create");
                assert_eq!(created["resolution"]["groups"][0]["status"], "committed");
                assert_eq!(created["dispatch"][0]["status"], "accepted_for_dispatch");
                None
            }
            3 => Some(("ticket-root-overview-next", "work_overview", json!({}))),
            4 => {
                let overview = result("ticket-root-overview-next");
                Some((
                    "ticket-root-noop",
                    "work_update",
                    json!({"message_id":overview["pending_message"]["input"]["message_id"],"proposal":{"groups":[]}}),
                ))
            }
            _ => None,
        };
        match call {
            Some((id, name, args)) => (
                json!({"tool_calls":[{"index":0,"id":id,"type":"function","function":{"name":name,"arguments":args.to_string()}}]}),
                "tool_calls",
            ),
            None => (json!({"content":"TICKET_SUPERVISOR_DISPATCHED"}), "stop"),
        }
    } else {
        (json!({"content":"auxiliary"}), "stop")
    };
    let event = json!({"id":"ticket-lifecycle","object":"chat.completion.chunk","choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .body(format!("data: {event}\n\ndata: [DONE]\n\n"))
}

pub struct Fixture {
    pub temp: std::path::PathBuf,
    pub data: std::path::PathBuf,
    pub base: String,
    pub client: reqwest::Client,
    pub host: Option<Host>,
    pub probe: web::Data<Probe>,
    pub synthetic_config: Vec<u8>,
    provider: actix_web::dev::ServerHandle,
}

pub fn fixture_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        // Fault/provider waits and offline CLI work can outlive the Host's
        // idle keep-alive. Match the existing ordinary-Root fixture clients:
        // each control request gets a fresh connection, without a retry.
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap()
}

#[allow(dead_code)] // Shared by integration targets using different fixture cases.
impl Fixture {
    pub async fn new() -> Self {
        Self::with_fault(None).await
    }
    pub async fn with_fault(fault: Option<(&str, &str)>) -> Self {
        Self::with_backend(fault, false).await
    }
    /// Physical Worker-PID fixtures explicitly select the retained process
    /// backend. Ordinary Ticket fixtures continue to exercise native tasks.
    pub async fn legacy_worker() -> Self {
        Self::legacy_worker_with_fault(None).await
    }
    pub async fn legacy_worker_with_fault(fault: Option<(&str, &str)>) -> Self {
        Self::with_backend(fault, true).await
    }
    async fn with_backend(fault: Option<(&str, &str)>, legacy_worker: bool) -> Self {
        let fixture_tmpdir = std::env::var_os("BAMBOO_TICKET_FIXTURE_TMPDIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/tmp"));
        let temp = tempfile::Builder::new()
            .prefix("bamboo-1481-ticket-lifecycle-")
            .tempdir_in(fixture_tmpdir)
            .unwrap()
            .keep();
        let data = temp.canonicalize().unwrap().join("host");
        eprintln!("Ticket fixture data: {}", data.display());
        std::fs::create_dir_all(&data).unwrap();
        let calls = web::Data::new(Probe {
            legacy_worker,
            ..Probe::default()
        });
        calls.ui_fixture.store(
            std::env::var_os("BAMBOO_TICKET_FIXTURE_STATIC_DIR").is_some(),
            Ordering::SeqCst,
        );
        let provider_calls = calls.clone();
        let server = HttpServer::new(move || {
            App::new()
                .app_data(provider_calls.clone())
                .route("/v1/chat/completions", web::post().to(provider))
                .route(
                    "/v1/models",
                    web::get().to(|| async {
                        HttpResponse::Ok().json(json!({"data":[{"id":"ticket-model"}]}))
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
        let mut synthetic_config = json!({"provider":"openai","setup":{"completed":true},
        "features":{"provider_model_ref":true,"ticket_mutation":true,"ticket_dispatch":true},
        "providers":{"openai":{"api_key":"fixture","base_url":url,"model":"ticket-model"}},
        "defaults":{"chat":{"provider":"openai","model":"ticket-model"}},
        "subagents":{"runtime":"actor","executor":"bamboo_runtime","max_concurrent":5}});
        if legacy_worker {
            synthetic_config["subagents"]["worker_bin"] = json!(env!("CARGO_BIN_EXE_bamboo"));
            synthetic_config["subagents"]["worker_args"] = json!(["subagent-worker"]);
        }
        let synthetic_config = serde_json::to_vec(&synthetic_config).unwrap();
        std::fs::write(data.join("config.json"), &synthetic_config).unwrap();
        let client = fixture_http_client();
        let mut host = start_with_fault(&data, fault);
        let base = ready(&client, &mut host).await;

        Self {
            temp,
            data,
            base,
            client,
            host: Some(host),
            probe: calls,
            synthetic_config,
            provider: provider_handle,
        }
    }
    pub async fn restart(&mut self) {
        self.restart_with_config_readiness(false).await;
    }

    pub async fn restart_after_boot_config(&mut self) {
        self.restart_with_config_readiness(true).await;
    }

    async fn restart_with_config_readiness(&mut self, wait_for_boot_config: bool) {
        drop(self.host.take());
        let mcp_revision = wait_for_boot_config.then(|| {
            // The public MCP document is editable JSON. Read its applied generation
            // from the same store as the Host before checking live readiness.
            bamboo_config::ConfigFacade::open(&self.data)
                .expect("open fixture configuration")
                .registry()
                .mcp
                .snapshot()
                .revision
        });
        let mut host = start(&self.data);
        self.base = wait_for_host(&self.client, &mut host, mcp_revision).await;
        self.host = Some(host);
    }
    pub async fn finish(mut self) {
        drop(self.host.take());
        self.probe.release.notify_waiters();
        self.provider.stop(false).await;
        std::fs::remove_dir_all(&self.temp).unwrap();
    }
}
