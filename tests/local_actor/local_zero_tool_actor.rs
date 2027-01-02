//! Real serve/SubAgent/Host with explicit legacy Worker and native Tokio fixtures.
//! Only the provider is simulated; native Tokio fixtures never select a Worker.
//! Explicit Ultra + a normally selected deny-all profile opts in; no manual claim.

#[path = "../support/actor_readiness.rs"]
mod actor_readiness;
use actix_web::{web, App, HttpResponse, HttpServer};
use bamboo_agent_core::storage::Storage;
use bamboo_domain::{
    ActorActivationFence, ActorActivationStatus, ActorDirectoryPort, ActorSnapshotLimits,
    ActorSnapshotPort, ActorSnapshotPrincipal, DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
};
use bamboo_storage::SessionStoreV2;
use serde_json::{json, Value};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Mutex,
    },
    time::Duration,
};

// A Host's chosen port is briefly unbound between reservation and exec.
// Keep this binary's other listeners out of that handoff; only startup is
// serialized, while the actual Actor/provider scenarios still run together.
static FIXTURE_LISTENER_ADMISSION: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const GLOB_DISCOVERY_ID: &str = "owned-discover-glob";

struct Probe {
    root_calls: AtomicUsize,
    followup_turn: AtomicUsize,
    child_calls: AtomicUsize,
    ready: AtomicBool,
    release: AtomicBool,
    wake: tokio::sync::Notify,
    requests: Mutex<Vec<Value>>,
    child_id: Mutex<Option<String>>,
    first_worker_run: Mutex<Option<(PathBuf, Vec<u8>)>>,
    data: PathBuf,
    workspace: PathBuf,
    reasoning: bool,
    replay: bool,
    glob: bool,
    correction: bool,
    retry: bool,
    recovery: bool,
    two: Option<TwoFollowups>,
    deliveries: Mutex<Vec<(bamboo_domain::SessionMessageId, u64)>>,
    runs: Mutex<Vec<(bamboo_subagent::MsgId, bamboo_subagent::RunSpec)>>,
    ack_fault: Mutex<Option<AckWriteFault>>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TwoFollowups {
    Complete,
    Overflow,
    SecondAckFailure,
}
fn followup_call(id: &str, index: usize) -> Value {
    let mut result = call(json!({"action":"send_message","child_session_id":id,
        "message":format!("OWNED_ROOT_CORRECTION_{index}"),"interrupt_running":false,"auto_run":false}));
    result["tool_calls"][0]["id"] = json!(format!("owned-followup-{index}"));
    result
}
fn two_root_step(body: &Value, probe: &Probe, round: usize) -> (Value, &'static str) {
    if round == 0 {
        return (
            call(json!({"action":"create","title":"Two corrections",
            "responsibility":"Answer each bounded input without tools",
            "prompt":"Return one plain reply per assigned input", "subagent_type":"plain-reply",
            "workspace":probe.workspace,"auto_run":true})),
            "tool_calls",
        );
    }
    let turn = probe.followup_turn.load(Ordering::SeqCst);
    let call_id = format!("owned-followup-{turn}");
    if turn == 0
        || body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["role"] == "tool" && m["tool_call_id"] == call_id)
    {
        return (json!({"content":"ROOT_DONE"}), "stop");
    }
    let id = probe.child_id.lock().unwrap().clone().unwrap();
    let mut delta = followup_call(&id, turn);
    if turn == 2 && probe.two == Some(TwoFollowups::Overflow) {
        let mut third = followup_call(&id, 3)["tool_calls"][0].clone();
        third["index"] = json!(1);
        delta["tool_calls"].as_array_mut().unwrap().push(third);
    }
    (delta, "tool_calls")
}
async fn root_tool_result(
    probe: &Probe,
    client: &reqwest::Client,
    base: &str,
    call_id: &str,
) -> Value {
    bamboo_infrastructure::test_support::within_secs(30, async {
        loop {
            let store = SessionStoreV2::for_test(probe.data.clone()).await;
            let parent = store.expect_session("plain-root").await;
            let results: Vec<_> = parent
                .messages
                .iter()
                .filter(|m| {
                    m.role == bamboo_domain::Role::Tool
                        && m.tool_call_id.as_deref() == Some(call_id)
                })
                .collect();
            assert!(results.len() <= 1, "unique actual Root Tool result");
            let rows: Value = poll_sessions(client, base).await.unwrap();
            let settled = rows["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["id"] == "plain-root" && row["is_running"] == false);
            if settled && !results.is_empty() {
                return serde_json::from_str(&results[0].content).unwrap_or_else(|_| {
                    panic!(
                        "actual {call_id} Tool result: {}",
                        bounded_diagnostic(&results[0].content, 512)
                    )
                });
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
}
async fn observe_two_provider(body: &Value, probe: &Probe, index: usize) {
    assert!(index < 3, "no fourth provider admission");
    assert!(body["tools"].is_null() || body["tools"].as_array().is_some_and(Vec::is_empty));
    let id = probe.child_id.lock().unwrap().clone().unwrap();
    let store = SessionStoreV2::shared_for_test(probe.data.clone()).await;
    let child = store.expect_session(&id).await;
    let actor = store.inspect_actor(&id).await.unwrap();
    assert_eq!(actor.actor.current_attempt, 1);
    assert_eq!(
        actor.activation.as_ref().unwrap().status,
        ActorActivationStatus::Running
    );
    let current = claimed_required_runs(&probe.data);
    assert_eq!(current.len(), 1, "actual single worker Run in physical cur");
    let message: bamboo_subagent::InboxMessage = serde_json::from_slice(&current[0].1).unwrap();
    let run = current[0].2.clone();
    assert_eq!(
        run.activation_run_id.as_deref(),
        Some(actor.activation.as_ref().unwrap().run_id.as_str())
    );
    assert_eq!(
        run.logical_session
            .as_ref()
            .unwrap()
            .creation
            .as_ref()
            .unwrap()
            .created_at,
        child.created_at
    );
    {
        let mut runs = probe.runs.lock().unwrap();
        assert_eq!(runs.len(), index);
        if let Some((previous_id, previous)) = runs.last() {
            assert_ne!(&message.id, previous_id);
            assert!(run.execution_epoch > previous.execution_epoch);
            assert_eq!(run.logical_session, previous.logical_session);
            assert_eq!(run.project_id, previous.project_id);
            assert_eq!(run.activation_run_id, previous.activation_run_id);
        }
        assert_eq!(run.initial_session_messages.len(), usize::from(index > 0));
        runs.push((message.id, run));
    }
    let inbox = bamboo_storage::FileSessionInbox::new(
        store.clone(),
        bamboo_domain::SessionInboxLimits::default(),
    );
    let deliveries = probe.deliveries.lock().unwrap().clone();
    for (i, (envelope, generation)) in deliveries.iter().enumerate() {
        let marker = format!("OWNED_ROOT_CORRECTION_{}", i + 1);
        let admitted = i < index;
        assert_eq!(
            body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|m| m["content"] == marker)
                .count(),
            usize::from(admitted)
        );
        assert_eq!(
            child
                .messages
                .iter()
                .filter(|m| m.id == envelope.as_str())
                .count(),
            usize::from(admitted)
        );
        assert_eq!(
            bamboo_domain::SessionInboxPort::was_admitted(&inbox, &id, envelope)
                .await
                .unwrap(),
            admitted
        );
        if admitted {
            let input = child
                .messages
                .iter()
                .position(|m| m.id == envelope.as_str())
                .unwrap();
            assert_eq!(
                child.messages[input - 1].content,
                format!("OWNED_REPLY_{i}")
            );
            assert!(child.session_inbox_admission().unwrap().contains(envelope));
            let admission = serde_json::to_value(child.session_inbox_admission().unwrap()).unwrap();
            assert_eq!(
                admission["admitted"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|row| row["id"] == envelope.as_str())
                    .unwrap()["sequence"]
                    .as_u64()
                    .unwrap(),
                *generation
            );
        }
    }
    if index == 1 && probe.two == Some(TwoFollowups::SecondAckFailure) {
        let path = probe
            .data
            .join(store.resolve_rel_path(&id).await.unwrap())
            .join("inbox/admitted");
        *probe.ack_fault.lock().unwrap() = Some(AckWriteFault::new(path));
    }
}
fn call(args: Value) -> Value {
    json!({"tool_calls":[{"index":0,"id":format!("subagent-{}",args["action"].as_str().unwrap()),"type":"function","function":{"name":"SubAgent","arguments":args.to_string()}}]})
}
fn provider_request_shape(body: &Value) -> String {
    let messages = body["messages"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let text_has = |needle: &str| {
        messages.iter().any(|message| {
            message["content"]
                .as_str()
                .is_some_and(|text| text.contains(needle))
        })
    };
    let mut diagnostic = json!({
        "stream":body["stream"].as_bool(),
        "messages":messages.len(),
        "roles":messages.iter().take(16).map(|m| match m["role"].as_str() {
            Some("system") => "system", Some("user") => "user", Some("assistant") => "assistant",
            Some("tool") => "tool", _ => "other",
        }).collect::<Vec<_>>(),
        "content_shapes":messages.iter().take(16).map(|m| {
            if m["content"].is_string() { "string" } else if m["content"].is_array() { "array" } else { "other" }
        }).collect::<Vec<_>>(),
        "tools":body["tools"].as_array().map(|tools| tools.iter().take(8).map(|tool| {
            tool["function"]["name"].as_str().unwrap_or("unknown").chars().take(32).collect::<String>()
        }).collect::<Vec<_>>()),
        "correction_exact":messages.iter().filter(|m| m["content"] == "CORRECTION_FROM_ACTUAL_ROOT").count(),
        "correction_embedded":text_has("CORRECTION_FROM_ACTUAL_ROOT"),
        "array_correction_text_parts":messages.iter().flat_map(|m| m["content"].as_array().into_iter().flatten()).filter(|part| part["text"].as_str().is_some_and(|text| text.contains("CORRECTION_FROM_ACTUAL_ROOT"))).count(),
        "assignment":text_has("Delegated child assignment"),
        "task_evaluation":text_has("You are a task progress evaluator"),
        "permission_reviewer":text_has("You are a security reviewer"),
        "max_tokens":body["max_tokens"].as_u64(),
        "max_completion_tokens":body["max_completion_tokens"].as_u64(),
    }).to_string();
    let mut end = diagnostic.len().min(1900);
    while !diagnostic.is_char_boundary(end) {
        end -= 1;
    }
    diagnostic.truncate(end);
    diagnostic
}
fn bounded_diagnostic(text: &str, cap: usize) -> &str {
    let mut end = text.len().min(cap);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}
async fn provider_host_phase(probe: &Probe) -> Value {
    let Some(id) = probe.child_id.lock().unwrap().clone() else {
        return json!({"child_id_available":false});
    };
    let Ok(store) = SessionStoreV2::new(probe.data.clone()).await else {
        return json!({"host_store_available":false});
    };
    let store = std::sync::Arc::new(store);
    let actor = store.inspect_actor(&id).await.ok().map(|entry| {
        json!({"attempt":entry.actor.current_attempt,"state":entry.actor.state,
            "activation":entry.activation.map(|a| json!({"status":a.status,
                "run_id":a.run_id,"inbox_generation":a.inbox_generation,"lease_expires_at":a.lease_expires_at}))})
    });
    let child = store.load_session(&id).await.ok().flatten();
    let inbox =
        bamboo_storage::FileSessionInbox::new(store, bamboo_domain::SessionInboxLimits::default());
    let backlog = bamboo_domain::SessionInboxPort::inspect(&inbox, &id)
        .await
        .ok()
        .map(|state| json!({"pending":state.pending,"claimed":state.claimed,"generation":state.generation}));
    let leases = bamboo_domain::SessionInboxPort::inspect_owned_leases(&inbox, &id, 2, chrono::Utc::now()).await
        .map(|leases| leases.into_iter().map(|lease| json!({"epoch":lease.epoch,"generation":lease.generation,"expired":lease.expired,"expires_at":lease.expires_at})).collect::<Vec<_>>()).ok();
    json!({"actor":actor,"last_run_status":child.as_ref().and_then(|c| c.last_run_status()),
        "last_run_error":child.as_ref().and_then(|c| c.last_run_error()).map(|e| bounded_diagnostic(&e, 512).to_owned()),
        "inbox":backlog,"leases":leases})
}
// The first Run deliberately emits unsupported reasoning. Only a refusal
// tagged with the retry Run can explain a missing second provider call.
fn retry_log<'a>(tail: &'a str, run_id: &str) -> Vec<&'a str> {
    let run = format!(r#"activation_run_id="{run_id}""#);
    let mut evidence = tail
        .lines()
        .rev()
        .filter(|line| {
            line.contains(&run)
                && (line.contains("plain Actor continuation unsupported")
                    || line.contains("Actor initial release")
                    || line.contains("Actor correction"))
        })
        .take(4)
        .map(|line| bounded_diagnostic(line, 1024))
        .collect::<Vec<_>>();
    evidence.reverse();
    evidence
}

fn print_bounded_retry_log(data: &Path, run_id: Option<&str>) {
    let tail = fixture_host_log_tail(data);
    for line in tail
        .lines()
        .filter(|line| {
            line.contains("Turn") && line.contains("failed") && line.contains("Retrying")
        })
        .take(4)
    {
        eprintln!(
            "actual existing Engine retry: {}",
            bounded_diagnostic(line, 1024)
        );
    }
    if let Some(run_id) = run_id {
        let evidence = retry_log(&tail, run_id);
        eprintln!("actual Child retry run={run_id} evidence={evidence:?}");
    }
}

#[test]
fn retry_log_distinguishes_first_failure_from_retry_refusal() {
    let log = concat!(
        "activation_run_id=\"first\" plain Actor continuation unsupported source_line=100\n",
        "activation_run_id=\"retry-other\" plain Actor continuation unsupported source_line=101\n",
        "activation_run_id=\"retry\" unrelated output\n",
        "activation_run_id=\"retry\" Actor initial release prefix changed before publication\n",
        "activation_run_id=\"retry\" plain Actor continuation unsupported source_line=102\n",
    );
    let evidence = retry_log(log, "retry");
    assert_eq!(evidence.len(), 2);
    assert!(evidence[0].contains("prefix changed"));
    assert!(evidence[1].contains("source_line=102"));
    assert!(retry_log(log, "absent").is_empty());
    let line = format!(
        "activation_run_id=\"retry\" Actor correction {}\n",
        "注".repeat(400)
    );
    let noisy = format!("{}{log}", line.repeat(8));
    let recent = retry_log(&noisy, "retry");
    assert_eq!(recent.len(), 4);
    assert!(recent.iter().all(|line| line.len() <= 1024));
    assert_eq!(recent[3], evidence[1]);
}

fn claimed_required_runs(data: &Path) -> Vec<(PathBuf, Vec<u8>, bamboo_subagent::RunSpec)> {
    use std::io::Read;
    let mut runs = Vec::new();
    for mailbox in std::fs::read_dir(data.join("broker/mailboxes"))
        .unwrap()
        .take(17)
    {
        let mailbox = mailbox.unwrap();
        if !mailbox
            .file_name()
            .to_str()
            .unwrap()
            .starts_with("required-worker-")
        {
            continue;
        }
        for entry in std::fs::read_dir(mailbox.path().join("cur"))
            .unwrap()
            .take(5)
        {
            let path = entry.unwrap().path();
            let mut bytes = Vec::new();
            let file = match std::fs::File::open(&path) {
                Ok(file) => file,
                // A completed Run can be ACKed between directory enumeration
                // and open; that no longer represents a claimed mailbox entry.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => panic!("cannot open claimed Run {}: {error}", path.display()),
            };
            file.take(256 * 1024 + 1).read_to_end(&mut bytes).unwrap();
            assert!(bytes.len() <= 256 * 1024);
            let message: bamboo_subagent::InboxMessage = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(message.kind, bamboo_subagent::InboxKind::Run);
            runs.push((path, bytes, serde_json::from_value(message.body).unwrap()));
        }
    }
    assert!(runs.len() <= 2);
    runs
}
async fn provider(body: web::Json<Value>, probe: web::Data<Probe>) -> HttpResponse {
    let body = body.into_inner();
    probe.requests.lock().unwrap().push(body.clone());
    let mut emits_reasoning = false;
    let (delta, finish) = if body["model"] == "plain-child" {
        let child_call = probe.child_calls.fetch_add(1, Ordering::SeqCst);
        eprintln!(
            "actual plain-child request index={child_call} shape={}",
            provider_request_shape(&body)
        );
        probe.ready.store(true, Ordering::SeqCst);
        while !probe.release.load(Ordering::SeqCst) {
            let wake = probe.wake.notified();
            if probe.release.load(Ordering::SeqCst) {
                break;
            }
            wake.await;
        }
        if probe.recovery {
            eprintln!("recovery provider index={child_call} passed release barrier");
        }
        if probe.two.is_some() {
            observe_two_provider(&body, &probe, child_call).await;
        }
        if probe.retry {
            {
                let runs = claimed_required_runs(&probe.data);
                let mut first = probe.first_worker_run.lock().unwrap();
                if child_call == 0 {
                    assert_eq!(runs.len(), 1);
                    assert!(runs[0].2.initial_session_messages.is_empty());
                    *first = Some((runs[0].0.clone(), runs[0].1.clone()));
                } else if child_call == 1 {
                    let (old_path, old_bytes) = first.as_ref().unwrap();
                    let old_message: bamboo_subagent::InboxMessage =
                        serde_json::from_slice(old_bytes).unwrap();
                    let old_spec: bamboo_subagent::RunSpec =
                        serde_json::from_value(old_message.body).unwrap();
                    // Once the first failed Outcome is durable, the worker may
                    // ACK and reclaim that Run before the retry reaches its
                    // provider. If it is still unACKed, its bytes stay intact.
                    if let Some(old) = runs.iter().find(|r| &r.0 == old_path) {
                        assert_eq!(&old.1, old_bytes, "old unACKed Run remains untouched");
                    }
                    let new = runs
                        .iter()
                        .find(|r| &r.0 != old_path)
                        .expect("new retry Run is claimed before provider entry");
                    assert_ne!(
                        new.0.parent().unwrap().parent(),
                        old_path.parent().unwrap().parent()
                    );
                    assert_eq!(new.2.logical_session, old_spec.logical_session);
                    assert_eq!(new.2.project_id, old_spec.project_id);
                    assert_ne!(new.2.activation_run_id, old_spec.activation_run_id);
                    assert_eq!(new.2.initial_session_messages.len(), 1);
                    let input = &new.2.initial_session_messages[0];
                    assert_eq!(
                        new.2.activation_run_id.as_ref(),
                        Some(&input.activation_run_id)
                    );
                    assert_eq!(
                        input.target_session_id,
                        new.2.logical_session.as_ref().unwrap().session_id
                    );
                    assert_eq!(input.canonical_claim_generation, 1);
                    eprintln!(
                        "actual retry delivery run={} generation={} envelope={}",
                        input.activation_run_id,
                        input.canonical_claim_generation,
                        input.envelope.id.as_str()
                    );
                    let mailbox = |path: &Path| {
                        path.parent()
                            .unwrap()
                            .parent()
                            .unwrap()
                            .file_name()
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .to_owned()
                    };
                    eprintln!(
                        "actual distinct worker mailboxes old={} new={}",
                        mailbox(old_path),
                        mailbox(&new.0)
                    );
                    assert_eq!(
                        new.2.logical_session.as_ref().unwrap().session_id,
                        probe.child_id.lock().unwrap().as_ref().unwrap().as_str()
                    );
                }
            }
            eprintln!(
                "actual plain-child request index={child_call} Host phase={}",
                provider_host_phase(&probe).await
            );
        }
        if probe.recovery && child_call == 1 {
            assert_eq!(child_call, 1, "one replacement provider entry");
            assert_eq!(
                body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|m| m["content"] == "CORRECTION_FROM_ACTUAL_ROOT")
                    .count(),
                1
            );
            let id = probe.child_id.lock().unwrap().clone().unwrap();
            let store = SessionStoreV2::shared_for_test(probe.data.clone()).await;
            let actor = store.inspect_actor(&id).await.unwrap();
            assert_eq!(actor.actor.current_attempt, 2);
            assert_eq!(
                actor.activation.unwrap().status,
                ActorActivationStatus::Running
            );
            let child = store.expect_session(&id).await;
            let input = child
                .messages
                .iter()
                .find(|m| m.content == "CORRECTION_FROM_ACTUAL_ROOT")
                .unwrap();
            assert!(input
                .metadata
                .as_ref()
                .unwrap()
                .get("_bamboo_owned_input_checkpoint")
                .is_some());
            let envelope_id = bamboo_domain::SessionMessageId::parse(input.id.clone()).unwrap();
            assert!(child
                .session_inbox_admission()
                .unwrap()
                .contains(&envelope_id));
            let inbox = bamboo_storage::FileSessionInbox::new(
                store,
                bamboo_domain::SessionInboxLimits::default(),
            );
            assert!(
                bamboo_domain::SessionInboxPort::was_admitted(&inbox, &id, &envelope_id)
                    .await
                    .unwrap(),
                "real permanent Host ACK precedes provider"
            );
            eprintln!("recovery provider index={child_call} passed permanent ACK check");
        }
        if (probe.correction || probe.retry) && child_call == 1 {
            assert_eq!(
                body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|message| message["content"] == "CORRECTION_FROM_ACTUAL_ROOT")
                    .count(),
                1
            );
            let id = probe.child_id.lock().unwrap().clone().unwrap();
            let store = SessionStoreV2::shared_for_test(probe.data.clone()).await;
            let canonical = store.expect_session(&id).await;
            if probe.retry {
                let entry = store.inspect_actor(&id).await.unwrap();
                assert_eq!(entry.actor.current_attempt, 2);
                assert_eq!(
                    entry.activation.unwrap().status,
                    ActorActivationStatus::Running
                );
                assert!(!canonical
                    .messages
                    .iter()
                    .any(|m| m.role == bamboo_domain::Role::Assistant));
            }
            let message = canonical
                .messages
                .iter()
                .find(|m| m.content == "CORRECTION_FROM_ACTUAL_ROOT")
                .unwrap();
            if probe.correction {
                let first = canonical
                    .messages
                    .iter()
                    .position(|m| m.content == "INITIAL_BEFORE_CORRECTION")
                    .unwrap();
                assert_eq!(canonical.messages[first + 1].id, message.id);
            }
            let envelope_id = bamboo_domain::SessionMessageId::parse(message.id.clone()).unwrap();
            assert!(
                canonical
                    .session_inbox_admission()
                    .unwrap()
                    .contains(&envelope_id),
                "Host first reply + correction checkpoint precede second provider admission"
            );
            let inbox = bamboo_storage::FileSessionInbox::new(
                store,
                bamboo_domain::SessionInboxLimits::default(),
            );
            assert!(
                bamboo_domain::SessionInboxPort::was_admitted(&inbox, &id, &envelope_id).await.unwrap(),
                "actual Host ACK must precede this provider request, not become true after admission"
            );
        }
        if probe.two.is_some() {
            (
                json!({"content":format!("OWNED_REPLY_{child_call}")}),
                "stop",
            )
        } else if probe.reasoning || (probe.retry && child_call == 0) {
            emits_reasoning = true;
            (json!({"content":"UNSUPPORTED_REPLY"}), "stop")
        } else if (probe.correction || probe.recovery) && child_call == 0 {
            (json!({"content":"INITIAL_BEFORE_CORRECTION"}), "stop")
        } else if probe.glob && child_call == 0 {
            (
                json!({"tool_calls":[{"index":0,"id":GLOB_DISCOVERY_ID,"type":"function","function":{
                    "name":DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,"arguments":r#"{"query":"Glob","limit":1}"#
                }}]}),
                "tool_calls",
            )
        } else if probe.glob && child_call == 1 {
            assert_eq!(body["tools"].as_array().unwrap().len(), 2);
            assert_eq!(body["tools"][0]["function"]["name"], "Glob");
            assert_eq!(
                body["tools"][1]["function"]["name"],
                DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
            );
            (
                json!({"tool_calls":[{"index":0,"id":"owned-glob-once","type":"function","function":{"name":"Glob","arguments":json!({"pattern":"owned-marker.txt","limit":1}).to_string()}}]}),
                "tool_calls",
            )
        } else {
            if probe.glob {
                let results: Vec<_> = body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|m| m["role"] == "tool" && m["tool_call_id"] == "owned-glob-once")
                    .collect();
                assert_eq!(results.len(), 1);
                assert!(results[0]["content"]
                    .as_str()
                    .unwrap()
                    .contains(probe.workspace.join("owned-marker.txt").to_str().unwrap()));
            }
            (json!({"content":"FENCED_PLAIN_REPLY"}), "stop")
        }
    } else if body["model"] == "plain-root" && body["tools"].to_string().contains("SubAgent") {
        let round = probe.root_calls.fetch_add(1, Ordering::SeqCst);
        if probe.two.is_some() {
            two_root_step(&body, &probe, round)
        } else {
            match round {
                0 => (
                    call(
                        json!({"action":"create","title":"Zero-tool Child","responsibility":if probe.glob {"Verify the assigned file using Glob once, then return one plain reply"} else {"Return exactly one plain answer; do not use tools"},"prompt":if probe.glob {"Find owned-marker.txt with Glob once and report the result"} else {"Respond with a plain answer inside this task boundary"},"subagent_type":if probe.glob {"explorer"} else {"plain-reply"},"workspace":probe.workspace,"auto_run":probe.correction || probe.retry}),
                    ),
                    "tool_calls",
                ),
                1 => {
                    let content = body["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .rev()
                        .find(|message| {
                            message["role"] == "tool"
                                && message["tool_call_id"] == "subagent-create"
                        })
                        .expect("actual Root SubAgent create tool result")["content"]
                        .as_str()
                        .unwrap();
                    let diagnostic: String = content.chars().take(512).collect();
                    let created: Value = serde_json::from_str(content).unwrap_or_else(|_| {
                        panic!("actual Root create did not return JSON: {diagnostic}")
                    });
                    assert_eq!(
                        created["status"],
                        if probe.correction || probe.retry {
                            "running_in_background"
                        } else {
                            "created"
                        },
                        "actual Root create failed: {diagnostic}"
                    );
                    let store = SessionStoreV2::for_test(probe.data.clone()).await;
                    let id = store
                        .list_index_entries()
                        .await
                        .into_iter()
                        .find(|row| row.parent_session_id.as_deref() == Some("plain-root"))
                        .unwrap()
                        .id;
                    *probe.child_id.lock().unwrap() = Some(id.clone());
                    if probe.recovery {
                        // Ordinary, pre-activation fixture configuration only: the
                        // Host still probes/spawns and writes every claim/placement.
                        let mut child = store.expect_session(&id).await;
                        child
                            .metadata
                            .insert("child_watchdog.max_total_secs".into(), "30".into());
                        store.save_session(&child).await.unwrap();
                    }
                    if probe.correction || probe.retry {
                        bamboo_infrastructure::test_support::within_secs(30, async {
                            while !probe.ready.load(Ordering::SeqCst) {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        })
                        .await;
                        if probe.retry {
                            bamboo_infrastructure::test_support::within_secs(60, async {
                                loop {
                                    let actual = store.inspect_actor(&id).await.unwrap();
                                    let child = store.expect_session(&id).await;
                                    if actual.activation.as_ref().unwrap().status
                                        == ActorActivationStatus::Failed
                                        && child.last_run_status().as_deref() == Some("error")
                                    {
                                        eprintln!(
                                            "actual first Failed run={} error={}",
                                            actual.activation.as_ref().unwrap().run_id,
                                            bounded_diagnostic(
                                                child.last_run_error().as_deref().unwrap_or("none"),
                                                512
                                            )
                                        );
                                        assert_eq!(actual.actor.current_attempt, 1);
                                        assert!(!child
                                            .messages
                                            .iter()
                                            .any(|m| m.role == bamboo_domain::Role::Assistant));
                                        break;
                                    }
                                    tokio::time::sleep(Duration::from_millis(10)).await;
                                }
                            })
                            .await;
                        }
                        (
                            call(json!({"action":"send_message","child_session_id":id,
                        "message":"CORRECTION_FROM_ACTUAL_ROOT","interrupt_running":false,"auto_run":true})),
                            "tool_calls",
                        )
                    } else {
                        (
                            call(
                                json!({"action":"run","child_session_id":id,"reset_to_last_user":false}),
                            ),
                            "tool_calls",
                        )
                    }
                }
                2 if probe.recovery => {
                    bamboo_infrastructure::test_support::within_secs(30, async {
                        while !probe.ready.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await;
                    (
                        call(
                            json!({"action":"send_message", "child_session_id":probe.child_id.lock().unwrap().clone().unwrap(),
                    "message":"CORRECTION_FROM_ACTUAL_ROOT", "interrupt_running":false, "auto_run":true}),
                        ),
                        "tool_calls",
                    )
                }
                4 if probe.recovery => (
                    call(
                        json!({"action":"run", "child_session_id":probe.child_id.lock().unwrap().clone().unwrap(),
                    "reset_to_last_user":false}),
                    ),
                    "tool_calls",
                ),
                2 if probe.replay => (
                    call(
                        json!({"action":"run","child_session_id":probe.child_id.lock().unwrap().clone().unwrap(),"reset_to_last_user":false}),
                    ),
                    "tool_calls",
                ),
                _ => (json!({"content":"ROOT_DONE"}), "stop"),
            }
        }
    } else {
        (json!({"content":"auxiliary"}), "stop")
    };
    // Keep the published #1414 reasoning-only fixture shape when adding this
    // correction case: answer+reasoning in one delta is not a ReasoningToken.
    let reasoning_event = if emits_reasoning {
        let reasoning = json!({"id":"plain-actor","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"reasoning_content":"UNSUPPORTED_NATIVE_REASONING"},"finish_reason":null}]});
        format!("data: {reasoning}\n\n")
    } else {
        String::new()
    };
    let event = json!({"id":"plain-actor","object":"chat.completion.chunk","choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .body(format!(
            "{reasoning_event}data: {event}\n\ndata: [DONE]\n\n"
        ))
}
// ACK-only real filesystem fault. No claim, placement, cursor or lease is
// authored by this helper; Unix root cannot provide this fault boundary.
struct AckWriteFault(PathBuf, std::fs::Permissions);
impl AckWriteFault {
    fn new(path: PathBuf) -> Self {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir_all(&path).unwrap();
        let original = std::fs::metadata(&path).unwrap().permissions();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o555)).unwrap();
        Self(path, original)
    }
}
impl Drop for AckWriteFault {
    fn drop(&mut self) {
        std::fs::set_permissions(&self.0, self.1.clone()).unwrap();
    }
}
async fn await_host_pre_ack_cut(
    probe: &Probe,
    id: &str,
    original_fence: &ActorActivationFence,
) -> (bamboo_domain::Session, chrono::DateTime<chrono::Utc>) {
    use bamboo_domain::SessionInboxPort;
    let store = SessionStoreV2::shared_for_test(probe.data.clone()).await;
    let inbox = bamboo_storage::FileSessionInbox::new(
        store.clone(),
        bamboo_domain::SessionInboxLimits::default(),
    );
    let host_log = probe.data.join("host.log");
    let child_field = format!("child_session_id={id} ");
    let run_field = format!("activation_run_id={:?}", original_fence.run_id);
    let cut = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let child = store.expect_session(id).await;
            let entry = store.inspect_actor(id).await.unwrap();
            let activation = entry.activation.as_ref().unwrap();
            // A rejected successor can overwrite the Session's latest error.
            // Require the actual ACK failure from the original Host activation.
            if activation.status == ActorActivationStatus::Failed
                && child.last_run_status().as_deref() == Some("error")
                && child.last_run_error().is_some()
                && std::fs::read_to_string(&host_log).is_ok_and(|log| {
                    log.lines().any(|line| {
                        line.contains("Actor correction ACK unresolved")
                            && line.contains(&child_field)
                            && line.contains(&run_field)
                    })
                })
            {
                assert_eq!(entry.actor.current_attempt, 1);
                assert_eq!(&activation.fence(), original_fence);
                let placement = activation.placement_ref.as_ref().unwrap();
                assert_eq!(placement.class, bamboo_domain::ActorPlacementClass::Local);
                assert!(placement
                    .lease_id
                    .starts_with("owned-initial-release-v1:required-worker-"));
                let input = child.messages.last().unwrap();
                assert_eq!(input.content, "CORRECTION_FROM_ACTUAL_ROOT");
                assert!(input
                    .metadata
                    .as_ref()
                    .unwrap()
                    .get("_bamboo_owned_input_checkpoint")
                    .is_some());
                assert!(!inbox
                    .was_admitted(
                        id,
                        &bamboo_domain::SessionMessageId::parse(input.id.clone()).unwrap()
                    )
                    .await
                    .unwrap());
                let leases = inbox
                    .inspect_owned_leases(id, 2, chrono::Utc::now())
                    .await
                    .unwrap();
                assert_eq!(leases.len(), 1);
                assert_eq!(leases[0].generation, 1);
                assert_eq!(leases[0].reclaim_count, 0);
                assert!(
                    leases[0].expires_at <= chrono::Utc::now() + chrono::Duration::seconds(100)
                );
                assert_eq!(
                    probe.child_calls.load(Ordering::SeqCst),
                    1,
                    "unreleased continuation has no provider admission"
                );
                return (child, leases[0].expires_at);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if cut.is_err() {
        panic!(
            "actual pre-ACK cut timeout for activation {}: {}; Host log tail: {}",
            original_fence.run_id,
            bounded_diagnostic(&provider_host_phase(probe).await.to_string(), 2048),
            fixture_host_log_tail(&probe.data)
        );
    }
    cut.unwrap()
}
struct HostCleanupReceipt {
    phase: &'static str,
    path: Option<PathBuf>,
    confirmed: bool,
}
struct Host(Child, Option<HostCleanupReceipt>);
impl Host {
    fn record_cleanup(&mut self, phase: &'static str, path: Option<PathBuf>) {
        self.1 = Some(HostCleanupReceipt {
            phase,
            path,
            confirmed: false,
        });
    }

    fn kill_and_wait(
        &mut self,
        reason: &'static str,
    ) -> (
        std::io::Result<()>,
        std::io::Result<std::process::ExitStatus>,
    ) {
        use std::io::Write;
        use std::os::unix::process::ExitStatusExt;
        let pid = self.0.id();
        let killed = self.0.kill();
        // Always attempt wait, including when kill fails. A failed cleanup is
        // evidence, never a reason to panic again while the test unwinds.
        let waited = self.0.wait();
        if let Some(receipt) = &mut self.1 {
            receipt.confirmed = killed.is_ok() && waited.is_ok();
            let value = json!({
                "schema_version":1, "owner":"native_actor_fixture", "phase":receipt.phase,
                "reason":reason, "pid":pid, "unwinding":std::thread::panicking(),
                "kill_success":killed.is_ok(), "kill_error":killed.as_ref().err().map(ToString::to_string),
                "wait_success":waited.is_ok(), "wait_error":waited.as_ref().err().map(ToString::to_string),
                "exit_code":waited.as_ref().ok().and_then(|status| status.code()),
                "exit_signal":waited.as_ref().ok().and_then(|status| status.signal()),
                "host_killed_and_waited":receipt.confirmed
            });
            // Stderr and the opt-in JSONL receipt retain the actual PID and
            // syscall outcomes on success and on ordinary assertion unwinding.
            let _ = writeln!(std::io::stderr(), "native Actor Host cleanup: {value}");
            if let Some(path) = &receipt.path {
                let written = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .and_then(|mut file| writeln!(file, "{value}"));
                if let Err(error) = written {
                    let _ = writeln!(
                        std::io::stderr(),
                        "native Actor cleanup receipt write failed: {error}"
                    );
                }
            }
        }
        (killed, waited)
    }
}
impl Drop for Host {
    fn drop(&mut self) {
        if !self.1.as_ref().is_some_and(|receipt| receipt.confirmed) {
            let _ = self.kill_and_wait("drop");
        }
    }
}
fn fixture_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        // Provider/fault cuts can outlive the Host's idle keep-alive window.
        // Open a fresh connection. Settlement polls own their bounded retry.
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap()
}

async fn run_idle_peer_sessions_fixture(body: &'static str) -> Result<(), String> {
    use std::error::Error;
    use std::io::{self, Read, Write};
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::sync::{mpsc, Arc};
    use std::time::Instant;

    const PEER_WINDOW: Duration = Duration::from_secs(3);

    fn accept_bounded(listener: &TcpListener) -> io::Result<TcpStream> {
        let deadline = Instant::now() + PEER_WINDOW;
        loop {
            match listener.accept() {
                Ok((peer, _)) => {
                    // Darwin inherits the listener's nonblocking mode. The
                    // bounded request reader below expects a blocking stream.
                    peer.set_nonblocking(false)?;
                    return Ok(peer);
                }
                Err(error)
                    if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn sessions_reply(peer: &mut TcpStream, body: &str, writing: impl FnOnce()) -> io::Result<()> {
        peer.set_read_timeout(Some(PEER_WINDOW))?;
        let mut request = Vec::new();
        let mut byte = [0];
        while !request.ends_with(b"\r\n\r\n") {
            peer.read_exact(&mut byte)?;
            request.push(byte[0]);
            if request.len() >= 8192 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "request head exceeded fixture limit",
                ));
            }
        }
        if !request.starts_with(b"GET /api/v1/sessions HTTP/1.1") {
            let line = String::from_utf8_lossy(
                request
                    .split(|byte| *byte == b'\r')
                    .next()
                    .unwrap_or_default(),
            );
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "unexpected fixture request line: {:?}",
                    bounded_diagnostic(&line, 160)
                ),
            ));
        }
        writing();
        write!(
            peer,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
            body.len()
        )?;
        peer.flush()
    }

    let _listener_admission = FIXTURE_LISTENER_ADMISSION.lock().await;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}/api/v1/sessions", listener.local_addr().unwrap());
    let (close_tx, close_rx) = mpsc::channel();
    let (closed_tx, closed_rx) = mpsc::channel();
    let (finished_tx, finished_rx) = mpsc::sync_channel(1);
    let phase = Arc::new(Mutex::new("accept first peer"));
    let current_phase = Arc::clone(&phase);
    let server = std::thread::spawn(move || {
        let record = |phase| *current_phase.lock().unwrap() = phase;
        // The listener, peer sockets, and idle-close channels are released
        // before publishing the terminal outcome.
        let result = (move || -> io::Result<()> {
            let mut first = accept_bounded(&listener)?;
            record("read first request head");
            sessions_reply(&mut first, body, || record("write first reply"))?;
            record("wait for explicit idle close");
            close_rx.recv_timeout(PEER_WINDOW).map_err(|error| {
                let kind = match error {
                    mpsc::RecvTimeoutError::Timeout => io::ErrorKind::TimedOut,
                    mpsc::RecvTimeoutError::Disconnected => io::ErrorKind::BrokenPipe,
                };
                io::Error::new(kind, error)
            })?;
            record("close first idle peer");
            let _ = first.shutdown(Shutdown::Both);
            closed_tx.send(()).map_err(io::Error::other)?;
            // The service remains alive and accepts the next connection. Only
            // the idle peer closes, as when the Host's keep-alive timer expires.
            record("accept second peer");
            let mut second = accept_bounded(&listener)?;
            record("read second request head");
            sessions_reply(&mut second, body, || record("write second reply"))
        })();
        let _ = finished_tx.send(result);
    });
    let client = fixture_http_client();
    let first: Result<Value, _> = match client.get(&url).send().await {
        Ok(response) => response.json().await.map_err(|error| ("body", error)),
        Err(error) => Err(("transport", error)),
    };
    let first = match first {
        Ok(value) => value,
        Err((client_phase, error)) => {
            // Release a peer waiting for idle-close admission before observing
            // it. A pending read or write cannot keep the failure path waiting.
            drop(close_tx);
            let peer = match finished_rx.recv_timeout(PEER_WINDOW) {
                Ok(result) => {
                    server.join().unwrap();
                    match result {
                        Ok(()) => "joined after successful I/O".to_owned(),
                        Err(error) => format!(
                            "joined with kind={:?}, raw_os_error={:?}, detail={:?}",
                            error.kind(),
                            error.raw_os_error(),
                            bounded_diagnostic(&error.to_string(), 256),
                        ),
                    }
                }
                Err(error) => format!("terminal I/O evidence unavailable ({error})"),
            };
            let phase = *phase.lock().unwrap();
            let chain: Vec<_> =
                std::iter::successors(Some(&error as &dyn Error), |cause| (*cause).source())
                    .take(8)
                    .map(|cause| bounded_diagnostic(&cause.to_string(), 256).to_owned())
                    .collect();
            let diagnostic = format!(
                "first sessions poll {url} failed during {client_phase}: peer_phase={phase:?}, peer={peer}, client_chain={chain:?}"
            );
            return Err(bounded_diagnostic(&diagnostic, 4096).to_owned());
        }
    };

    close_tx.send(()).unwrap();
    // Keep this current-thread client reactor from consuming the idle EOF
    // until the peer confirms closure. No wall-clock expiry or retry is used.
    closed_rx.recv_timeout(PEER_WINDOW).unwrap();
    let second = client.get(&url).send().await;
    let second = match second {
        Ok(response) => response.json::<Value>().await,
        Err(error) => Err(error),
    };
    server.join().unwrap();
    assert!(
        second.is_ok(),
        "sessions poll after idle peer close: {second:?}"
    );
    assert_eq!(second.unwrap(), first);
    finished_rx
        .try_recv()
        .expect("owned peer published its outcome")
        .expect("live service accepted the second poll");
    Ok(())
}

#[actix_web::test]
async fn fixture_sessions_poll_survives_idle_peer_close() {
    run_idle_peer_sessions_fixture(r#"{"sessions":[{"id":"plain-root","is_running":false}]}"#)
        .await
        .unwrap_or_else(|diagnostic| panic!("{diagnostic}"));
}

#[actix_web::test]
async fn fixture_first_sessions_body_failure_releases_and_reports_the_owned_peer() {
    let diagnostic = run_idle_peer_sessions_fixture("not JSON")
        .await
        .expect_err("the real HTTP body cannot decode as JSON");

    for evidence in [
        "failed during body",
        "peer_phase=\"wait for explicit idle close\"",
        "joined with kind=BrokenPipe, raw_os_error=None",
        "client_chain=[",
        "expected ident",
    ] {
        assert!(diagnostic.contains(evidence), "{diagnostic}");
    }
    assert!(diagnostic.len() <= 4096, "{diagnostic}");
    eprintln!("{diagnostic}");
}

const SESSIONS_POLL_ATTEMPTS: usize = 3;

#[derive(Debug, thiserror::Error)]
enum SessionsPollError {
    #[error(transparent)]
    Request(#[from] reqwest::Error),
    #[error("GET /sessions returned {0}")]
    Status(reqwest::StatusCode),
}

fn interrupted_sessions_poll(error: &SessionsPollError) -> bool {
    let SessionsPollError::Request(error) = error else {
        return matches!(
            error,
            SessionsPollError::Status(reqwest::StatusCode::REQUEST_TIMEOUT)
        );
    };
    std::iter::successors(std::error::Error::source(error), |cause| cause.source()).any(|cause| {
        cause.downcast_ref::<std::io::Error>().is_some_and(|io| {
            matches!(
                io.kind(),
                std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::UnexpectedEof
            )
        }) || cause
            .downcast_ref::<serde_json::Error>()
            .is_some_and(serde_json::Error::is_eof)
    })
}

async fn poll_sessions(client: &reqwest::Client, base: &str) -> Result<Value, SessionsPollError> {
    let url = format!("{base}/sessions");
    let mut retries_left = SESSIONS_POLL_ATTEMPTS - 1;
    loop {
        let result = async {
            let response = client.get(&url).send().await?;
            let status = response.status();
            if !status.is_success() {
                return Err(SessionsPollError::Status(status));
            }
            Ok(response.json().await?)
        }
        .await;
        let Err(error) = &result else {
            return result;
        };
        if retries_left == 0 || !interrupted_sessions_poll(error) {
            return result;
        }
        // The owning loop still enforces its original settlement deadline.
        retries_left -= 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[derive(Clone, Copy)]
enum FixtureSessionsReply {
    Reset,
    Http(&'static str, &'static str),
}

async fn scripted_sessions_poll(
    replies: &[FixtureSessionsReply],
) -> Result<Value, SessionsPollError> {
    use std::os::fd::AsRawFd;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let _listener_admission = FIXTURE_LISTENER_ADMISSION.lock().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/api/v1", listener.local_addr().unwrap());
    let serve = async move {
        for reply in replies {
            let (mut peer, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(peer.read_u8().await.unwrap());
                assert!(request.len() < 8192, "bounded request head");
            }
            assert!(request.starts_with(b"GET /api/v1/sessions HTTP/1.1"));
            match reply {
                FixtureSessionsReply::Reset => {
                    // Closing a socket with zero linger sends a TCP reset.
                    let linger = libc::linger {
                        l_onoff: 1,
                        l_linger: 0,
                    };
                    // SAFETY: the live peer fd and linger pointer are valid for setsockopt.
                    let rc = unsafe {
                        libc::setsockopt(
                            peer.as_raw_fd(),
                            libc::SOL_SOCKET,
                            libc::SO_LINGER,
                            (&linger as *const libc::linger).cast(),
                            std::mem::size_of_val(&linger) as libc::socklen_t,
                        )
                    };
                    assert_eq!(rc, 0, "set TCP reset: {}", std::io::Error::last_os_error());
                }
                FixtureSessionsReply::Http(status, body) => {
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    peer.write_all(response.as_bytes()).await.unwrap();
                }
            }
        }
    };
    let client = fixture_http_client();
    let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(poll_sessions(&client, &base), serve)
    })
    .await
    .expect("scripted sessions polls must complete within their deadline");
    result
}

#[actix_web::test]
async fn fixture_sessions_poll_retries_reset_and_truncated_json() {
    use FixtureSessionsReply::{Http, Reset};

    let rows = scripted_sessions_poll(&[
        Reset,
        Http("200 OK", r#"{"sessions":["#),
        Http(
            "200 OK",
            r#"{"sessions":[{"id":"plain-root","is_running":false}]}"#,
        ),
    ])
    .await
    .expect("bounded retries should recover both interrupted reads");
    assert_eq!(rows["sessions"][0]["is_running"], false);
}

#[actix_web::test]
async fn fixture_sessions_poll_preserves_nontransient_and_exhausted_errors() {
    use FixtureSessionsReply::Http;

    let invalid = scripted_sessions_poll(&[Http("200 OK", r#"{"sessions":!}"#)]).await;
    assert!(matches!(invalid, Err(SessionsPollError::Request(error)) if error.is_decode()));
    let rejected = scripted_sessions_poll(&[Http("503 Unavailable", r#"{"sessions":[]}"#)]).await;
    assert!(matches!(
        rejected,
        Err(SessionsPollError::Status(
            reqwest::StatusCode::SERVICE_UNAVAILABLE
        ))
    ));
    let exhausted =
        scripted_sessions_poll(&[Http("200 OK", r#"{"sessions":["#); SESSIONS_POLL_ATTEMPTS]).await;
    assert!(matches!(exhausted, Err(SessionsPollError::Request(error)) if error.is_decode()));
}

#[actix_web::test]
async fn fixture_sessions_poll_retries_http_request_timeout() {
    use FixtureSessionsReply::Http;

    let rows = scripted_sessions_poll(&[
        Http("408 Request Timeout", ""),
        Http("200 OK", r#"{"sessions":[]}"#),
    ])
    .await
    .expect("an isolated HTTP request timeout should recover");
    assert_eq!(rows["sessions"], json!([]));
}

#[actix_web::test]
async fn fixture_sessions_poll_exhausts_http_request_timeout() {
    use FixtureSessionsReply::Http;

    let exhausted =
        scripted_sessions_poll(&[Http("408 Request Timeout", ""); SESSIONS_POLL_ATTEMPTS]).await;
    assert!(matches!(
        exhausted,
        Err(SessionsPollError::Status(
            reqwest::StatusCode::REQUEST_TIMEOUT
        ))
    ));
}

fn fixture_host_log_tail(data: &Path) -> String {
    match actor_readiness::current_log_tail(&data.join("host.log"), 0) {
        Ok(tail) => String::from_utf8_lossy(&tail).into_owned(),
        Err(error) => format!("fixture Host log unavailable: {error}"),
    }
}

#[test]
fn fixture_host_log_tail_is_bounded_and_preserves_latest_diagnostic() {
    let data = tempfile::tempdir().unwrap();
    let mut bytes = b"discarded-startup-prefix".to_vec();
    bytes.extend(vec![b'x'; 32 * 1024]);
    bytes.extend(b"\nfixture-owned startup failure\n");
    std::fs::write(data.path().join("host.log"), bytes).unwrap();
    let tail = fixture_host_log_tail(data.path());
    assert_eq!(tail.len(), 16 * 1024);
    assert!(!tail.contains("discarded-startup-prefix"));
    assert!(tail.ends_with("fixture-owned startup failure\n"));
}

fn start_with_static_dir(data: &Path, port: u16, static_dir: Option<&Path>) -> (Host, u64) {
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(data.join("host.log"))
        .unwrap();
    use std::io::Write;
    writeln!(
        log,
        "fixture Host start port={port} at {}",
        chrono::Utc::now()
    )
    .unwrap();
    let log_start = log.metadata().unwrap().len();
    let mut command = Command::new(env!("CARGO_BIN_EXE_bamboo"));
    if let Some(static_dir) = static_dir {
        command.arg("serve").arg("--static-dir").arg(static_dir);
    } else {
        command.arg("serve");
    }
    let child = command
        .args([
            "--bind",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--data-dir",
        ])
        .arg(data)
        .current_dir(data)
        .env("HOME", data.join("home"))
        .env("BAMBOO_JIANDU_DATA_DIR", data.join("jiandu"))
        // Keep tracing field names and values contiguous in the captured log.
        .env("NO_COLOR", "1")
        .env("RUST_LOG", "info")
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .unwrap();
    (Host(child, None), log_start)
}

async fn start_discovered_host(
    data: &Path,
    client: &reqwest::Client,
    scenario: &str,
) -> (Host, SocketAddr) {
    let (mut host, log_start) = start_with_static_dir(data, 0, None);
    let address = actor_readiness::ready(&mut host.0, client, None, data, log_start, scenario)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    (host, address)
}

#[actix_web::test]
async fn startup_failure_reads_only_the_current_launch_before_teardown() {
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path();
    let log = data.join("host.log");
    let prefix = b"STALE_LAUNCH\n";
    std::fs::write(&log, [prefix.as_slice(), b"current diagnostic\n"].concat()).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_bamboo"))
        .arg("--version")
        .current_dir(data)
        .env("HOME", data)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    child.wait().unwrap();
    let client = fixture_http_client();
    for missing in [false, true] {
        if missing {
            std::fs::remove_file(&log).unwrap();
        }
        let error = actor_readiness::ready(
            &mut child,
            &client,
            Some(([127, 0, 0, 1], 1).into()),
            data,
            prefix.len() as u64,
            "scenario=message_only stage=recovery",
        )
        .await
        .unwrap_err();
        for fact in [
            "scenario=message_only stage=recovery",
            "endpoint=127.0.0.1:1",
            "Host exited",
            "attempts=0 in_flight=false",
            if missing {
                "current-launch log unavailable"
            } else {
                "current diagnostic"
            },
        ] {
            assert!(error.contains(fact), "{error}");
        }
        assert!(error.contains(&format!("pid={}", child.id())));
        assert!(!error.contains("STALE_LAUNCH"));
    }
}

#[actix_web::test]
async fn initial_zero_tool_host_ignores_an_older_healthy_listener() {
    let _admission = FIXTURE_LISTENER_ADMISSION.lock().await;
    let previous = tempfile::tempdir().unwrap();
    let current = tempfile::tempdir().unwrap();
    let client = fixture_http_client();
    let (_previous_host, previous_address) = start_discovered_host(
        previous.path(),
        &client,
        "scenario=stale_listener stage=previous",
    )
    .await;
    // The old endpoint can still return healthy while the new Host starts.
    std::fs::write(
        current.path().join("host.log"),
        format!("Unified server running on http://{previous_address}\n"),
    )
    .unwrap();
    let (_current_host, address) = start_discovered_host(
        current.path(),
        &client,
        "scenario=stale_listener stage=current",
    )
    .await;
    assert_ne!(address, previous_address);
    assert_eq!(
        std::net::TcpListener::bind(address)
            .expect_err("the current Host owns its listener")
            .kind(),
        std::io::ErrorKind::AddrInUse
    );
}
async fn fixture(
    ultra: bool,
    reasoning: bool,
    correction: bool,
    glob: bool,
    retry: bool,
    recovery: bool,
) {
    Box::pin(fixture_with_followups(
        ultra, reasoning, correction, glob, retry, recovery, None,
    ))
    .await;
}
async fn fixture_with_followups(
    ultra: bool,
    reasoning: bool,
    correction: bool,
    glob: bool,
    retry: bool,
    recovery: bool,
    two: Option<TwoFollowups>,
) {
    let listener_admission = FIXTURE_LISTENER_ADMISSION.lock().await;
    let temp = tempfile::tempdir().unwrap();
    let temp_root = temp.path().canonicalize().unwrap();
    let data = temp_root.join("host");
    let workspace = temp_root.join("workspace");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();
    let projects = bamboo_projects::ProjectStore::open(&data).unwrap();
    let project = projects
        .create_with_project_path("plain", None, workspace.to_string_lossy(), vec![])
        .unwrap();
    let agents = projects.paths().project_home(&project.id).join("agents");
    std::fs::create_dir_all(&agents).unwrap();
    // This is the public named-profile selection path, not a test capability switch.
    if glob {
        std::fs::write(workspace.join("owned-marker.txt"), "actual read-only file").unwrap();
    }
    std::fs::write(agents.join(if glob {"explorer.md"} else {"plain-reply.md"}), if glob {
        "---\nschema_version: 1\nname: explorer\ndescription: Verify one assigned file\nmodel_hint: openai:plain-child\ntools:\n  allow: [Glob]\n  deny: [Bash]\n---\nUse Glob exactly once for the assigned file, then return one plain answer.\n"
    } else {
        "---\nschema_version: 1\nname: plain-reply\ndescription: One bounded plain reply\nmodel_hint: openai:plain-child\ntools:\n  deny: [Bash, Read, Glob, Edit, Write]\n---\nDo not use tools; return one plain answer and stop.\n"
    }).unwrap();
    let probe = web::Data::new(Probe {
        root_calls: AtomicUsize::new(0),
        followup_turn: AtomicUsize::new(0),
        child_calls: AtomicUsize::new(0),
        ready: AtomicBool::new(false),
        release: AtomicBool::new(false),
        wake: Default::default(),
        requests: Mutex::new(vec![]),
        child_id: Mutex::new(None),
        first_worker_run: Mutex::new(None),
        data: data.clone(),
        workspace: workspace.clone(),
        reasoning,
        replay: ultra && !reasoning && !correction && !glob && !retry && !recovery && two.is_none(),
        correction,
        glob,
        retry,
        recovery,
        two,
        deliveries: Mutex::new(vec![]),
        runs: Mutex::new(vec![]),
        ack_fault: Mutex::new(None),
    });
    let server_probe = probe.clone();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(server_probe.clone())
            .route("/v1/chat/completions", web::post().to(provider))
            .route(
                "/v1/models",
                web::get().to(|| async {
                    HttpResponse::Ok()
                        .json(json!({"data":[{"id":"plain-root"},{"id":"plain-child"}]}))
                }),
            )
    })
    .workers(1)
    .bind(("127.0.0.1", 0))
    .unwrap();
    let provider_url = format!("http://{}/v1", server.addrs()[0]);
    let running = server.run();
    let handle = running.handle();
    actix_web::rt::spawn(running);
    std::fs::write(data.join("config.json"),serde_json::to_vec(&json!({"provider":"openai","features":{"provider_model_ref":true},"providers":{"openai":{"api_key":"fixture","base_url":provider_url,"model":"plain-root","runtime_models":["plain-root","plain-child"]}},"defaults":{"chat":{"provider":"openai","model":"plain-root"}},"subagents":{"runtime":"actor","executor":"bamboo_runtime","worker_bin":env!("CARGO_BIN_EXE_bamboo"),"worker_args":["subagent-worker"],"max_concurrent":1}})).unwrap()).unwrap();
    let client = fixture_http_client();
    let scenario = format!("scenario=zero_tool ultra={ultra} reasoning={reasoning} correction={correction} glob={glob} retry={retry} recovery={recovery} followups={two:?}");
    let (mut host, address) =
        start_discovered_host(&data, &client, &format!("{scenario} stage=initial")).await;
    let mut base = format!("http://{address}/api/v1");
    drop(listener_admission);
    let response = client.post(format!("{base}/chat")).json(&json!({"session_id":"plain-root","message":"Delegate one plain answer","model":"plain-root","provider":"openai","model_ref":{"provider":"openai","model":"plain-root"},"thinking_mode":if ultra {"ultra"} else {"standard"},"permission_mode":"bypass","workspace_path":workspace,"project_id":project.id})).send().await.unwrap();
    assert!(
        response.status().is_success(),
        "chat: {}",
        response.text().await.unwrap()
    );
    if two.is_some() {
        let created = root_tool_result(&probe, &client, &base, "subagent-create").await;
        assert_eq!(created["status"], "running_in_background");
        *probe.child_id.lock().unwrap() =
            Some(created["child_session_id"].as_str().unwrap().to_owned());
    }
    bamboo_infrastructure::test_support::within_secs(60, async {
        while !probe.ready.load(Ordering::SeqCst) {
            assert!(host.0.try_wait().unwrap().is_none(), "actual Host exited");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let id = probe.child_id.lock().unwrap().clone().unwrap();
    let store = SessionStoreV2::for_test(data.clone()).await;
    let before = store.expect_session(&id).await;
    assert_eq!(before.root_session_id, "plain-root");
    assert_eq!(before.parent_session_id.as_deref(), Some("plain-root"));
    assert_eq!(before.spawn_depth, 1);
    let binding: Value = serde_json::from_str(&before.metadata["child.named_profile.v1"]).unwrap();
    assert_eq!(
        binding["tools"],
        if glob { json!(["Glob"]) } else { json!([]) }
    );
    if glob {
        assert!(before.agent_runtime_state.as_ref().unwrap().read_only);
    }
    let mut recovery_prefix = None;
    if recovery {
        let inbox = bamboo_storage::FileSessionInbox::new(
            SessionStoreV2::shared_for_test(data.clone()).await,
            bamboo_domain::SessionInboxLimits::default(),
        );
        // run(false) suspends the Root; a real new Root turn sends the live correction.
        bamboo_infrastructure::test_support::within_secs(30, async {
            loop {
                let parent = store.expect_session("plain-root").await;
                if parent.last_run_status().as_deref() == Some("suspended") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        let initial = store.inspect_actor(&id).await.unwrap();
        assert_eq!(initial.actor.current_attempt, 1);
        let initial_activation = initial.activation.as_ref().unwrap();
        assert_eq!(initial_activation.status, ActorActivationStatus::Running);
        let original_fence = initial_activation.fence();
        assert_eq!(probe.child_calls.load(Ordering::SeqCst), 1);
        let response = client.post(format!("{base}/chat")).json(&json!({"session_id":"plain-root","message":"Correct the same running Child now","model":"plain-root","provider":"openai"})).send().await.unwrap();
        let status = response.status();
        assert!(
            status.is_success(),
            "actual Root correction chat: {status}; {}",
            bounded_diagnostic(&response.text().await.unwrap_or_default(), 512)
        );
        // An activated Root's chat queues and activates this input itself.
        // Observe its actual Tool receipt below; a redundant execute can race
        // the automatic turn's completion and legitimately report completed.
        let pending = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let backlog = bamboo_domain::SessionInboxPort::inspect(&inbox, &id)
                    .await
                    .unwrap();
                let parent = store.expect_session("plain-root").await;
                let delivered = parent.messages.iter().rev().find(|m| {
                    m.role == bamboo_domain::Role::Tool
                        && m.tool_call_id.as_deref() == Some("subagent-send_message")
                });
                if let (true, Some(delivered)) = (backlog.activation_pending(), delivered) {
                    let receipt: Value = serde_json::from_str(&delivered.content).unwrap();
                    assert_eq!(receipt["message"], "CORRECTION_FROM_ACTUAL_ROOT");
                    assert_eq!(receipt["inbox_generation"], 1);
                    assert_eq!(
                        (backlog.pending, backlog.claimed, backlog.generation),
                        (1, 0, 1)
                    );
                    let current = store.inspect_actor(&id).await.unwrap();
                    assert_eq!(current.actor.current_attempt, 1);
                    let activation = current.activation.as_ref().unwrap();
                    assert_eq!(activation.status, ActorActivationStatus::Running);
                    assert_eq!(activation.fence(), original_fence);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            pending.is_ok(),
            "actual pending correction timeout: {}",
            bounded_diagnostic(&provider_host_phase(&probe).await.to_string(), 2048)
        );
        // The receipt can become durable while the Root turn still owns a
        // writer. Let that turn settle before checking the Child's exact
        // ancestor bytes at the pre-ACK fault boundary.
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let rows: Value = poll_sessions(&client, &base).await.unwrap();
                if rows["sessions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|row| row["id"] == "plain-root" && row["is_running"] == false)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("actual Root turn settles before the Child pre-ACK cut");
        let fault = AckWriteFault::new(
            data.join(store.resolve_rel_path(&id).await.unwrap())
                .join("inbox/admitted"),
        );
        probe.release.store(true, Ordering::SeqCst);
        probe.wake.notify_waiters();
        let (cut, deadline) = await_host_pre_ack_cut(&probe, &id, &original_fence).await;
        let parent_done = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let parent = store.expect_session("plain-root").await;
                if probe.root_calls.load(Ordering::SeqCst) >= 4
                    && parent.last_run_status().as_deref() == Some("completed")
                    && parent.messages.last().is_some_and(|m| {
                        m.role == bamboo_domain::Role::Assistant && m.content == "ROOT_DONE"
                    })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            parent_done.is_ok(),
            "actual Parent ROOT_DONE timeout (calls={}): {}",
            probe.root_calls.load(Ordering::SeqCst),
            bounded_diagnostic(&provider_host_phase(&probe).await.to_string(), 2048)
        );
        assert_eq!(probe.child_calls.load(Ordering::SeqCst), 1);
        drop(host); // Actual kill/wait; absence of Host is not our pre-release proof.
        drop(fault);
        probe.release.store(false, Ordering::SeqCst);
        let delay = (deadline - chrono::Utc::now()).to_std().unwrap_or_default();
        tokio::time::sleep(delay + Duration::from_millis(10)).await;
        let restart_admission = FIXTURE_LISTENER_ADMISSION.lock().await;
        let (restarted, address) =
            start_discovered_host(&data, &client, &format!("{scenario} stage=recovery")).await;
        host = restarted;
        base = format!("http://{address}/api/v1");
        drop(restart_admission);
        let cold_cut = SessionStoreV2::for_test(data.clone())
            .await
            .expect_session(&id)
            .await;
        assert_eq!(
            serde_json::to_value(&cold_cut.messages).unwrap(),
            serde_json::to_value(&cut.messages).unwrap()
        );
        recovery_prefix = Some(cut);
        let response = client.post(format!("{base}/chat")).json(&json!({"session_id":"plain-root","message":"Recover the same checkpointed Child through run(false)","model":"plain-root","provider":"openai"})).send().await.unwrap();
        let status = response.status();
        assert!(
            status.is_success(),
            "actual cold Root recovery chat: {status}; {}",
            bounded_diagnostic(&response.text().await.unwrap_or_default(), 512)
        );
        // The persisted Root remains activated after restart. Its chat input
        // starts recovery; the real Child provider below proves the handoff.
        bamboo_infrastructure::test_support::within_secs(60, async {
            while probe.child_calls.load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
    }
    let requests = probe.requests.lock().unwrap().clone();
    let role_description = requests
        .iter()
        .filter(|body| body["model"] == "plain-root")
        .filter_map(|body| body["tools"].as_array())
        .flatten()
        .find(|tool| tool["function"]["name"] == "SubAgent")
        .and_then(|tool| {
            tool["function"]["parameters"]["properties"]["role"]["description"].as_str()
        })
        .expect("the actual parent receives the SubAgent role description");
    assert!(role_description.contains("Roles can use shell tools when permitted by the runtime"));
    let child_wire = requests
        .iter()
        .find(|body| body["model"] == "plain-child")
        .unwrap();
    let child_prompt = child_wire["messages"].to_string();
    assert_eq!(child_prompt.matches("Child Tool Availability").count(), 1);
    assert_eq!(
        child_prompt
            .matches("Current Session capabilities: ")
            .count(),
        1
    );
    let details = child_wire["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|message| {
            message["content"]
                .as_str()?
                .split_once("Current Session capabilities: ")
                .map(|(_, data)| data)
        })
        .unwrap();
    let facts = serde_json::Deserializer::from_str(details)
        .into_iter::<Value>()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(facts["role"], "restricted_child");
    assert_eq!(
        facts["profile"],
        if glob { "explorer" } else { "plain-reply" }
    );
    assert_eq!(facts["ceiling"], "native_leaf");
    assert_eq!(facts["delegate_child"], "unavailable");
    if glob {
        assert!(child_prompt.contains("built-in shell command tool is unavailable on this request"));
        assert!(child_prompt.contains("Use tool discovery when offered"));
    } else {
        assert!(child_prompt.contains("This child request has no tools"));
    }
    assert!(
        (glob
            && child_wire["tools"].as_array().is_some_and(|tools| {
                tools.len() == 1
                    && tools[0]["function"]["name"] == DISCOVERY_CONTROL_FALLBACK_TOOL_NAME
            }))
            || (!glob
                && (child_wire["tools"].is_null()
                    || child_wire["tools"].as_array().is_some_and(Vec::is_empty)))
    );
    let mut original_activation = None;
    if ultra {
        let running = store.inspect_actor(&id).await.unwrap();
        assert_eq!(running.actor.actor_id, id);
        assert_eq!(running.actor.session_created_at, before.created_at);
        assert_eq!(
            running.activation.as_ref().unwrap().status,
            ActorActivationStatus::Running
        );
        assert_eq!(running.actor.current_attempt, if recovery { 2 } else { 1 });
        original_activation = running.activation;
    }
    if correction {
        let inbox = bamboo_storage::FileSessionInbox::new(
            SessionStoreV2::shared_for_test(data.clone()).await,
            bamboo_domain::SessionInboxLimits::default(),
        );
        bamboo_infrastructure::test_support::within_secs(30, async {
            loop {
                let backlog = bamboo_domain::SessionInboxPort::inspect(&inbox, &id)
                    .await
                    .unwrap();
                if backlog.activation_pending() {
                    let actual = store.expect_session(&id).await;
                    assert!(!actual
                        .messages
                        .iter()
                        .any(|m| m.content == "CORRECTION_FROM_ACTUAL_ROOT"));
                    break;
                }
                assert!(
                    host.0.try_wait().unwrap().is_none(),
                    "actual Host exited before eligible correction delivery"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        // The Inbox receipt is durable before the Root turn finishes its own
        // transcript write. Keep the Child's first provider response held until
        // that ordinary Root writer settles, so this fixture tests a live
        // correction without racing the ancestor-byte publication barrier.
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let rows: Value = poll_sessions(&client, &base).await.unwrap();
                if rows["sessions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|row| row["id"] == "plain-root" && row["is_running"] == false)
                {
                    break;
                }
                assert!(host.0.try_wait().unwrap().is_none(), "actual Host exited");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("actual Root correction turn settles before Child reply release");
    }
    if let Some(mode) = two {
        let inbox = bamboo_storage::FileSessionInbox::new(
            SessionStoreV2::shared_for_test(data.clone()).await,
            bamboo_domain::SessionInboxLimits::default(),
        );
        for turn in 1..=2 {
            probe.followup_turn.store(turn, Ordering::SeqCst);
            // An actual ordinary Root turn, not a held Child's unavailable model successor.
            let response = client
                .post(format!("{base}/chat"))
                .json(&json!({
                "session_id":"plain-root", "message":format!("Queue owned correction turn {turn}"),
                "model":"plain-root", "provider":"openai"}))
                .send()
                .await
                .unwrap();
            assert!(
                response.status().is_success(),
                "actual correction chat: {}",
                bounded_diagnostic(&response.text().await.unwrap(), 512)
            );
            // Chat activates the existing Root. Wait for its unique canonical
            // Tool result and settled runner instead of starting it again.
            let end = if turn == 2 && mode == TwoFollowups::Overflow {
                3
            } else {
                turn
            };
            for index in turn..=end {
                let result =
                    root_tool_result(&probe, &client, &base, &format!("owned-followup-{index}"))
                        .await;
                assert_eq!(result["status"], "message_delivered_live");
                assert_eq!(result["child_session_id"], id);
                assert_eq!(result["message"], format!("OWNED_ROOT_CORRECTION_{index}"));
                probe.deliveries.lock().unwrap().push((
                    bamboo_domain::SessionMessageId::parse(result["message_id"].as_str().unwrap())
                        .unwrap(),
                    result["inbox_generation"].as_u64().unwrap(),
                ));
            }
            let backlog = bamboo_domain::SessionInboxPort::inspect(&inbox, &id)
                .await
                .unwrap();
            assert_eq!(
                (backlog.pending, backlog.claimed, backlog.generation),
                (end, 0, end as u64)
            );
            assert!(backlog.activation_pending());
            let current = store.inspect_actor(&id).await.unwrap();
            assert_eq!(
                current.activation.as_ref().unwrap().fence(),
                original_activation.as_ref().unwrap().fence()
            );
            assert_eq!(current.actor.current_attempt, 1);
            let actual = store.expect_session(&id).await;
            assert_eq!(actual.created_at, before.created_at);
            assert_eq!(actual.project_id_meta(), before.project_id_meta());
            assert!(!actual
                .messages
                .iter()
                .any(|m| m.content.starts_with("OWNED_ROOT_CORRECTION_")));
            assert_eq!(probe.child_calls.load(Ordering::SeqCst), 1);
        }
    }
    probe.release.store(true, Ordering::SeqCst);
    probe.wake.notify_waiters();
    let completed = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let child = store.expect_session(&id).await;
            let status = child.last_run_status();
            if matches!(status.as_deref(), Some("completed" | "error" | "cancelled"))
                && (!retry
                    || store
                        .inspect_actor(&id)
                        .await
                        .unwrap()
                        .actor
                        .current_attempt
                        == 2)
            {
                if !ultra && !reasoning {
                    assert_eq!(
                        status.as_deref(),
                        Some("completed"),
                        "actual Child failed before its reply was durable: {:?}",
                        child.last_run_error()
                    );
                    // Legacy runtime status and the canonical transcript live
                    // in separate files. Wait for both writes to be visible.
                    if child
                        .messages
                        .iter()
                        .any(|message| message.content == "FENCED_PLAIN_REPLY")
                    {
                        break child;
                    }
                } else {
                    break child;
                }
            }
            assert!(host.0.try_wait().unwrap().is_none(), "actual Host exited");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let completed = match completed {
        Ok(child) => child,
        Err(error) => {
            eprintln!("terminal wait timeout: data={} host_pid={} host_exit={:?} release={} ready={} root_calls={} child_calls={}",
                data.display(), host.0.id(), host.0.try_wait(), probe.release.load(Ordering::SeqCst),
                probe.ready.load(Ordering::SeqCst), probe.root_calls.load(Ordering::SeqCst), probe.child_calls.load(Ordering::SeqCst));
            match tokio::time::timeout(Duration::from_secs(3), provider_host_phase(&probe)).await {
                Ok(phase) => eprintln!(
                    "terminal wait Host phase={}",
                    bounded_diagnostic(&phase.to_string(), 4096)
                ),
                Err(_) => eprintln!("terminal wait diagnostic store read timed out"),
            }
            use std::io::{Read, Seek, SeekFrom};
            if let Ok(mut log) = std::fs::File::open(data.join("host.log")) {
                let length = log.metadata().map(|meta| meta.len()).unwrap_or(0);
                if log
                    .seek(SeekFrom::Start(length.saturating_sub(8192)))
                    .is_ok()
                {
                    let mut tail = Vec::new();
                    if log.take(8192).read_to_end(&mut tail).is_ok() {
                        eprintln!(
                            "terminal wait Host log tail: {}",
                            String::from_utf8_lossy(&tail)
                        );
                    }
                }
            }
            panic!("actual Child terminal status timed out: {error}");
        }
    };
    if probe.replay {
        bamboo_infrastructure::test_support::within_secs(60, async {
            loop {
                let parent = store.expect_session("plain-root").await;
                if parent
                    .messages
                    .iter()
                    .any(|message| message.content == "ROOT_DONE")
                {
                    break;
                }
                assert!(host.0.try_wait().unwrap().is_none(), "actual Host exited");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        assert!(
            probe.root_calls.load(Ordering::SeqCst) >= 4,
            "actual second SubAgent run was dispatched"
        );
    }
    if let Some(mode) = two {
        finish_two_fixture(
            &probe,
            mode,
            host,
            store,
            &client,
            &base,
            before,
            original_activation.unwrap(),
        )
        .await;
        handle.stop(false).await;
        return;
    }
    let child_calls = probe.child_calls.load(Ordering::SeqCst);
    let expected_calls = if glob && !reasoning {
        3
    } else if correction || retry || recovery {
        2
    } else {
        1
    };
    if child_calls != expected_calls {
        let actor = store.inspect_actor(&id).await;
        if retry {
            let run_id = actor
                .as_ref()
                .ok()
                .and_then(|entry| entry.activation.as_ref())
                .map(|a| a.run_id.as_str());
            print_bounded_retry_log(&data, run_id);
        }
        let actor = actor.map(|entry| {
            json!({"state":entry.actor.state,"attempt":entry.actor.current_attempt,
                "activation":entry.activation.map(|a| json!({"status":a.status,
                    "run_id":a.run_id,"inbox_generation":a.inbox_generation}))})
        });
        let inbox = bamboo_storage::FileSessionInbox::new(
            SessionStoreV2::shared_for_test(data.clone()).await,
            bamboo_domain::SessionInboxLimits::default(),
        );
        let backlog = bamboo_domain::SessionInboxPort::inspect(&inbox, &id).await;
        let mut diagnostic = json!({
            "status":completed.last_run_status(),
            "error":completed.last_run_error().map(|s| s.chars().take(384).collect::<String>()),
            "actor":actor.map_err(|e| e.to_string()),
            "inbox":backlog.map(|b| json!({"pending":b.pending,"claimed":b.claimed,
                "generation":b.generation,"eligible":b.activation_generation,"oldest":b.oldest_generation})).map_err(|e| e.to_string()),
            "tail":completed.messages.iter().rev().take(3).map(|m| json!({
                "id":m.id,"role":m.role,"content":m.content.chars().take(128).collect::<String>(),
                "owned_marker":m.metadata.as_ref().is_some_and(|v| v.get("_bamboo_owned_input_checkpoint").is_some())
            })).collect::<Vec<_>>()
        }).to_string();
        let mut end = diagnostic.len().min(2048);
        while !diagnostic.is_char_boundary(end) {
            end -= 1;
        }
        diagnostic.truncate(end);
        assert_eq!(
            child_calls, expected_calls,
            "actual Child phase: {diagnostic}"
        );
    }
    if ultra {
        let finished = store.inspect_actor(&id).await.unwrap();
        let finished_activation = finished.activation.unwrap();
        if correction {
            let original = original_activation.as_ref().unwrap();
            assert_eq!(
                finished_activation.lease_expires_at,
                original.lease_expires_at
            );
            assert_eq!(finished_activation.lease_owner, original.lease_owner);
            assert_eq!(finished_activation.lease_epoch, original.lease_epoch);
        }
        if retry {
            let original = original_activation.as_ref().unwrap();
            assert_eq!(finished.actor.current_attempt, 2);
            assert!(finished_activation.lease_epoch > original.lease_epoch);
            assert_ne!(finished_activation.run_id, original.run_id);
            assert_ne!(finished_activation.lease_owner, original.lease_owner);
        }
        assert_eq!(
            finished_activation.status,
            if reasoning {
                ActorActivationStatus::Failed
            } else {
                ActorActivationStatus::Succeeded
            },
            "actual terminal: status={:?}, error={:?}",
            completed.last_run_status(),
            completed
                .last_run_error()
                .map(|error| error.chars().take(384).collect::<String>())
        );
    } else {
        let observed = store
            .actor_subtree_snapshot(
                ActorSnapshotPrincipal::host_owner(),
                "plain-root",
                &id,
                ActorSnapshotLimits::default(),
            )
            .await
            .unwrap();
        assert!(observed
            .nodes
            .iter()
            .find(|node| node.actor_id == id)
            .unwrap()
            .activation
            .is_none());
    }
    assert_eq!(
        completed
            .messages
            .iter()
            .filter(|message| message.content == "FENCED_PLAIN_REPLY")
            .count(),
        usize::from(!reasoning)
    );
    assert!(!completed
        .messages
        .iter()
        .any(|message| message.content.contains("UNSUPPORTED_REPLY")));
    // Genuine cold reopen, without a live worker/Host cache or a manual authority claim.
    drop(host);
    drop(store);
    let reopened = SessionStoreV2::shared_for_test(data).await;
    let cold = reopened.expect_session(&id).await;
    assert_eq!(cold.id, before.id);
    assert_eq!(cold.created_at, before.created_at);
    assert_eq!(cold.parent_session_id, before.parent_session_id);
    assert_eq!(
        serde_json::to_value(&cold.messages).unwrap(),
        serde_json::to_value(&completed.messages).unwrap()
    );
    if glob && !reasoning {
        assert!(!cold.messages.iter().any(|message| {
            message.tool_call_id.as_deref() == Some(GLOB_DISCOVERY_ID)
                || message
                    .tool_calls
                    .iter()
                    .flatten()
                    .any(|call| call.id == GLOB_DISCOVERY_ID)
        }));
        let tail = &cold.messages[cold.messages.len() - 3..];
        assert_eq!(tail[0].role, bamboo_domain::Role::Assistant);
        let calls = tail[0].tool_calls.as_ref().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].id, "owned-glob-once");
        assert_eq!(calls[0].function.name, "Glob");
        assert_eq!(tail[1].role, bamboo_domain::Role::Tool);
        assert_eq!(tail[1].tool_call_id.as_deref(), Some("owned-glob-once"));
        assert_eq!(tail[1].tool_success, Some(true));
        assert!(tail[1].content.contains("owned-marker.txt"));
        assert_eq!(tail[2].content, "FENCED_PLAIN_REPLY");
        assert!(tail.iter().all(|m| m.reasoning.is_none()));
        assert!(tail[0].metadata.is_none());
        assert!(tail[2].has_only_final_reply_turn_stats());
        let lifecycle = tail[1].metadata.as_ref().unwrap();
        assert!(lifecycle["elapsed_ms"].as_u64().is_some());
        assert_eq!(
            lifecycle,
            &json!({
                "elapsed_ms": lifecycle["elapsed_ms"], "is_mutating": false,
                "auto_approved": true, "tool_name": "Glob", "success": true,
            })
        );
    }
    if correction {
        assert!(
            bamboo_domain::PermissionAuditSnapshot::from_metadata(&cold.metadata)
                .unwrap()
                .audit_revision
                > bamboo_domain::PermissionAuditSnapshot::from_metadata(&before.metadata)
                    .unwrap()
                    .audit_revision,
            "the second Run must durably confirm a fresh Host permission audit"
        );
        let first = cold
            .messages
            .iter()
            .position(|m| m.content == "INITIAL_BEFORE_CORRECTION")
            .unwrap();
        assert_eq!(cold.messages[first].role, bamboo_domain::Role::Assistant);
        assert_eq!(cold.messages[first + 1].role, bamboo_domain::Role::User);
        assert_eq!(
            cold.messages[first + 1].content,
            "CORRECTION_FROM_ACTUAL_ROOT"
        );
        assert_eq!(
            cold.messages[first + 2].role,
            bamboo_domain::Role::Assistant
        );
        assert_eq!(cold.messages[first + 2].content, "FENCED_PLAIN_REPLY");
        assert_eq!(first + 3, cold.messages.len());
        assert_eq!(
            cold.messages
                .iter()
                .filter(|m| m.metadata.as_ref().is_some_and(|metadata| metadata
                    .get("_bamboo_owned_input_checkpoint")
                    .is_some()))
                .count(),
            1
        );
        let message = cold
            .messages
            .iter()
            .find(|m| m.content == "CORRECTION_FROM_ACTUAL_ROOT")
            .unwrap();
        assert_eq!(
            cold.messages
                .iter()
                .filter(|m| m.content == "CORRECTION_FROM_ACTUAL_ROOT")
                .count(),
            1
        );
        let envelope_id = bamboo_domain::SessionMessageId::parse(message.id.clone()).unwrap();
        assert!(cold
            .session_inbox_admission()
            .unwrap()
            .contains(&envelope_id));
        let inbox = bamboo_storage::FileSessionInbox::new(
            reopened.clone(),
            bamboo_domain::SessionInboxLimits::default(),
        );
        assert!(
            bamboo_domain::SessionInboxPort::was_admitted(&inbox, &id, &envelope_id)
                .await
                .unwrap()
        );
        let backlog = bamboo_domain::SessionInboxPort::inspect(&inbox, &id)
            .await
            .unwrap();
        assert_eq!((backlog.pending, backlog.claimed), (0, 0));
    }
    if retry {
        assert_eq!(cold.root_session_id, before.root_session_id);
        assert_eq!(cold.spawn_depth, before.spawn_depth);
        assert_eq!(cold.project_id_meta(), before.project_id_meta());
        let corrective = cold
            .messages
            .iter()
            .position(|m| m.content == "CORRECTION_FROM_ACTUAL_ROOT")
            .unwrap();
        assert_eq!(
            serde_json::to_value(&cold.messages[..corrective]).unwrap(),
            serde_json::to_value(&before.messages).unwrap()
        );
        assert_eq!(cold.messages[corrective].role, bamboo_domain::Role::User);
        assert_eq!(cold.messages[corrective + 1].content, "FENCED_PLAIN_REPLY");
        assert_eq!(corrective + 2, cold.messages.len());
        assert_eq!(
            cold.messages
                .iter()
                .filter(|m| m
                    .metadata
                    .as_ref()
                    .is_some_and(|v| v.get("_bamboo_owned_input_checkpoint").is_some()))
                .count(),
            1
        );
        let id =
            bamboo_domain::SessionMessageId::parse(cold.messages[corrective].id.clone()).unwrap();
        assert!(cold.session_inbox_admission().unwrap().contains(&id));
        let inbox = bamboo_storage::FileSessionInbox::new(
            reopened.clone(),
            bamboo_domain::SessionInboxLimits::default(),
        );
        assert!(
            bamboo_domain::SessionInboxPort::was_admitted(&inbox, &cold.id, &id)
                .await
                .unwrap()
        );
        let backlog = bamboo_domain::SessionInboxPort::inspect(&inbox, &cold.id)
            .await
            .unwrap();
        assert_eq!(
            (backlog.pending, backlog.claimed, backlog.generation),
            (0, 0, 1)
        );
        assert!(reopened
            .finish_activation(
                &original_activation.as_ref().unwrap().fence(),
                chrono::Utc::now(),
                bamboo_domain::ActorActivationFinish::Failed
            )
            .await
            .is_err());
        assert_eq!(
            serde_json::to_value(&reopened.expect_session(&cold.id).await.messages).unwrap(),
            serde_json::to_value(&cold.messages).unwrap()
        );
    }
    if recovery {
        let prefix = recovery_prefix.as_ref().unwrap();
        assert_eq!(probe.child_calls.load(Ordering::SeqCst), 2);
        assert_eq!(cold.created_at, before.created_at);
        assert_eq!(cold.project_id_meta(), before.project_id_meta());
        assert_eq!(
            serde_json::to_value(&cold.messages[..prefix.messages.len()]).unwrap(),
            serde_json::to_value(&prefix.messages).unwrap()
        );
        assert_eq!(cold.messages.len(), prefix.messages.len() + 1);
        assert_eq!(cold.messages.last().unwrap().content, "FENCED_PLAIN_REPLY");
        assert_eq!(
            cold.messages[cold.messages.len() - 3].content,
            "INITIAL_BEFORE_CORRECTION"
        );
        assert_eq!(
            cold.messages[cold.messages.len() - 2].content,
            "CORRECTION_FROM_ACTUAL_ROOT"
        );
        assert_eq!(
            cold.messages
                .iter()
                .filter(|m| m
                    .metadata
                    .as_ref()
                    .is_some_and(|v| v.get("_bamboo_owned_input_checkpoint").is_some()))
                .count(),
            1
        );
        let inbox = bamboo_storage::FileSessionInbox::new(
            reopened.clone(),
            bamboo_domain::SessionInboxLimits::default(),
        );
        let backlog = bamboo_domain::SessionInboxPort::inspect(&inbox, &id)
            .await
            .unwrap();
        assert_eq!(
            (backlog.pending, backlog.claimed, backlog.generation),
            (0, 0, 1)
        );
    }
    if ultra {
        assert_eq!(
            reopened
                .inspect_actor(&id)
                .await
                .unwrap()
                .actor
                .current_attempt,
            if retry || recovery { 2 } else { 1 }
        );
    }
    handle.stop(false).await;
}
#[actix_web::test]
async fn actual_zero_tool_child_uses_host_actor_commit_and_preserves_legacy() {
    for (ultra, reasoning) in [(true, false), (true, true), (false, false)] {
        Box::pin(fixture(ultra, reasoning, false, false, false, false)).await;
    }
}

#[actix_web::test]
async fn actual_owned_readonly_glob_has_one_pair_and_cold_host_history() {
    Box::pin(fixture(true, false, false, true, false, false)).await;
}

#[actix_web::test]
async fn actual_owned_child_admits_root_correction_before_second_provider() {
    Box::pin(fixture(true, false, true, false, false, false)).await;
}

#[actix_web::test]
async fn actual_failed_owned_child_retries_one_new_root_input() {
    Box::pin(fixture(true, false, false, false, true, false)).await;
}

#[actix_web::test]
async fn actual_run_false_recovers_one_expired_pre_ack_checkpoint() {
    Box::pin(fixture(true, false, false, false, false, true)).await;
}

async fn finish_two_fixture(
    probe: &Probe,
    mode: TwoFollowups,
    mut host: Host,
    store: SessionStoreV2,
    client: &reqwest::Client,
    base: &str,
    before: bamboo_domain::Session,
    original: bamboo_domain::ActorActivation,
) {
    let id = before.id.clone();
    let expected_calls = if mode == TwoFollowups::SecondAckFailure {
        2
    } else {
        3
    };
    // Observe actual runner finalization, including any pending-successor attempt.
    bamboo_infrastructure::test_support::within_secs(30, async {
        loop {
            let rows: Value = poll_sessions(client, base).await.unwrap();
            let row = rows["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["id"] == id)
                .unwrap();
            let parent = store.expect_session("plain-root").await;
            let root_settled = rows["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["id"] == "plain-root" && r["is_running"] == false);
            if row["is_running"] == false
                && root_settled
                && parent.last_run_status().as_deref() == Some("completed")
            {
                assert!(
                    parent
                        .messages
                        .iter()
                        .any(|m| m.role == bamboo_domain::Role::Assistant
                            && m.content == "ROOT_DONE"),
                    "actual settled parent successor"
                );
                break;
            }
            assert!(host.0.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(probe.child_calls.load(Ordering::SeqCst), expected_calls);
    assert_eq!(probe.runs.lock().unwrap().len(), expected_calls);
    let finished = store.inspect_actor(&id).await.unwrap();
    assert_eq!(finished.actor.current_attempt, 1);
    let activation = finished.activation.unwrap();
    assert_eq!(activation.run_id, original.run_id);
    assert_eq!(activation.lease_owner, original.lease_owner);
    assert_eq!(activation.lease_epoch, original.lease_epoch);
    assert_eq!(activation.lease_expires_at, original.lease_expires_at);
    // A pending Inbox item can start an unsupported successor and replace the
    // original Session error. Use the settled Session only for final status;
    // the Actor activation and cold Inbox state below carry the durable proof.
    let completed = store.expect_session(&id).await;
    assert_eq!(
        activation.status,
        if mode == TwoFollowups::Complete {
            ActorActivationStatus::Succeeded
        } else {
            ActorActivationStatus::Failed
        },
        "actual status={:?} error={:?}",
        completed.last_run_status(),
        completed
            .last_run_error()
            .map(|e| e.chars().take(384).collect::<String>())
    );
    assert_eq!(
        completed.last_run_status().as_deref(),
        Some(if mode == TwoFollowups::Complete {
            "completed"
        } else {
            "error"
        })
    );
    if mode == TwoFollowups::SecondAckFailure {
        // The unadmitted successor may fail after the original ACK failure and
        // replace the Session's latest error. The Host log records the ACK
        // failure while the durable Inbox state below proves it was preserved.
        let host_log = std::fs::read_to_string(probe.data.join("host.log")).unwrap();
        assert!(
            host_log.contains("Actor correction ACK unresolved"),
            "actual Host did not log the ACK failure; final Child error: {:?}",
            completed.last_run_error()
        );
    }
    host.0.kill().unwrap();
    host.0.wait().unwrap();
    drop(host);
    drop(store);
    drop(probe.ack_fault.lock().unwrap().take());
    let cold_store = SessionStoreV2::shared_for_test(probe.data.clone()).await;
    let cold = cold_store.expect_session(&id).await;
    assert_eq!(cold.created_at, before.created_at);
    assert_eq!(cold.project_id_meta(), before.project_id_meta());
    assert_eq!(cold.root_session_id, before.root_session_id);
    assert_eq!(cold.parent_session_id, before.parent_session_id);
    let first = cold
        .messages
        .iter()
        .position(|m| m.content == "OWNED_REPLY_0")
        .unwrap();
    let expected_tail: Vec<_> = (0..expected_calls)
        .flat_map(|i| {
            [
                Some(format!("OWNED_REPLY_{i}")),
                (i < 2).then(|| format!("OWNED_ROOT_CORRECTION_{}", i + 1)),
            ]
        })
        .flatten()
        .collect();
    assert_eq!(
        cold.messages[first..]
            .iter()
            .map(|m| m.content.clone())
            .collect::<Vec<_>>(),
        expected_tail
    );
    assert_eq!(
        cold.messages
            .iter()
            .filter(|m| m
                .metadata
                .as_ref()
                .is_some_and(|v| v.get("_bamboo_owned_input_checkpoint").is_some()))
            .count(),
        2
    );
    let inbox = bamboo_storage::FileSessionInbox::new(
        cold_store.clone(),
        bamboo_domain::SessionInboxLimits::default(),
    );
    let deliveries = probe.deliveries.lock().unwrap().clone();
    for (i, (envelope, _)) in deliveries.into_iter().enumerate() {
        assert_eq!(
            cold.messages
                .iter()
                .filter(|m| m.id == envelope.as_str())
                .count(),
            usize::from(i < 2)
        );
        assert_eq!(
            cold.session_inbox_admission().unwrap().contains(&envelope),
            i < 2
        );
        assert_eq!(
            bamboo_domain::SessionInboxPort::was_admitted(&inbox, &id, &envelope)
                .await
                .unwrap(),
            i < expected_calls - 1
        );
    }
    let backlog = bamboo_domain::SessionInboxPort::inspect(&inbox, &id)
        .await
        .unwrap();
    assert_eq!(
        (backlog.pending, backlog.claimed),
        match mode {
            TwoFollowups::Complete => (0, 0),
            TwoFollowups::Overflow => (1, 0),
            TwoFollowups::SecondAckFailure => (0, 1),
        }
    );
    assert_eq!(
        probe.child_calls.load(Ordering::SeqCst),
        expected_calls,
        "no hidden fourth provider after actual Host settled"
    );
}
#[actix_web::test]
async fn actual_owned_child_admits_two_corrections_and_preserves_overflow_and_ack_failure() {
    for mode in [
        TwoFollowups::Complete,
        TwoFollowups::Overflow,
        TwoFollowups::SecondAckFailure,
    ] {
        Box::pin(fixture_with_followups(
            true,
            false,
            false,
            false,
            false,
            false,
            Some(mode),
        ))
        .await;
    }
}

const ROOT_CATALOG_REPLIES: [&str; 3] = [
    "F1_STANDARD_CATALOG_OK",
    "F1_ULTRA_CATALOG_OK",
    "F1_ULTRA_CONTINUATION_OK",
];
const ROOT_CATALOG_TASKS: [&str; 3] = [
    "Report the Standard catalog check.",
    "Report the first Ultra catalog check.",
    "Report the same Ultra Root catalog again.",
];
const ROOT_CATALOG_OWNERSHIP: &str = "If authorized, let each owner read their inputs first. Split independent checks when requested or if it saves time or context. Keep necessary discovery and verification.";

// This fixture's initial Ultra input has one request-only user-role advisory.
// Never search past an unrelated turn for a marker from an earlier request.
fn root_catalog_task(messages: &[Value]) -> Option<usize> {
    let (last, previous) = messages.split_last()?;
    let input = if last["role"] == "user" && last["content"] == ROOT_CATALOG_OWNERSHIP {
        previous.last()?
    } else {
        last
    };
    if input["role"] != "user" {
        return None;
    }
    ROOT_CATALOG_TASKS
        .iter()
        .position(|task| input["content"] == *task)
}

#[derive(Default)]
struct RootCatalogProbe {
    requests: Mutex<Vec<Value>>,
    titles: Mutex<Vec<usize>>,
    auxiliary: Mutex<Vec<Value>>,
}

async fn root_catalog_provider(
    body: web::Json<Value>,
    probe: web::Data<RootCatalogProbe>,
) -> HttpResponse {
    let body = body.into_inner();
    let last_user = body["messages"]
        .as_array()
        .and_then(|messages| {
            messages
                .iter()
                .rev()
                .find(|message| message["role"] == "user")
        })
        .and_then(|message| message["content"].as_str());
    let title_task = body["messages"].as_array().and_then(|messages| {
        let [system, user] = messages.as_slice() else {
            return None;
        };
        if system["role"] != "system"
            || user["role"] != "user"
            || !body["tools"].as_array().is_some_and(Vec::is_empty)
        {
            return None;
        }
        let evidence: Value = serde_json::from_str(user["content"].as_str()?).ok()?;
        let excerpts = evidence["conversation_excerpts"].as_array()?;
        let title_prompt = bamboo_engine::title_gen::build_title_messages("");
        if system["content"] != title_prompt[0].content.as_str() {
            return None;
        }
        ROOT_CATALOG_TASKS[..2].iter().position(|task| {
            excerpts
                .iter()
                .any(|excerpt| excerpt["role"] == "user" && excerpt["text"] == *task)
        })
    });
    let reply = if let Some(ordinal) = title_task {
        let mut titles = probe.titles.lock().unwrap();
        assert!(!titles.contains(&ordinal), "duplicate Root title request");
        titles.push(ordinal);
        assert!(titles.len() <= 2, "more than two Root title requests");
        r#"{"title":"Root Catalog Test"}"#
    } else if let Some(ordinal) = body["messages"]
        .as_array()
        .and_then(|rows| root_catalog_task(rows))
    {
        assert_eq!(body["model"], "catalog-root");
        let tools = body["tools"]
            .as_array()
            .expect("actual Root provider tools array");
        let names: Vec<_> = tools
            .iter()
            .map(|tool| {
                tool["function"]["name"]
                    .as_str()
                    .expect("registered provider execution name")
            })
            .collect();
        let unique: std::collections::BTreeSet<_> = names.iter().copied().collect();
        assert_eq!(unique.len(), names.len(), "duplicate provider tool schemas");
        let mut requests = probe.requests.lock().unwrap();
        assert_eq!(
            requests.len(),
            ordinal,
            "duplicate or out-of-order Root task marker: {}",
            ROOT_CATALOG_TASKS[ordinal]
        );
        requests.push(body.clone());
        drop(requests);
        let count = |name| names.iter().filter(|candidate| **candidate == name).count();
        assert_eq!(
            count("SubAgent"),
            1,
            "Root task marker {} has provider names {:?}",
            ROOT_CATALOG_TASKS[ordinal],
            names.iter().take(32).collect::<Vec<_>>()
        );
        assert_eq!(
            count("ask_agent"),
            0,
            "Root model sees only the logical SubAgent facade: {}",
            ROOT_CATALOG_TASKS[ordinal]
        );
        assert_eq!(
            count("deploy_agent"),
            0,
            "Root model sees only the logical SubAgent facade: {}",
            ROOT_CATALOG_TASKS[ordinal]
        );
        assert_eq!(
            count("cluster"),
            0,
            "Root model cannot deploy physical capacity directly: {}",
            ROOT_CATALOG_TASKS[ordinal]
        );
        ROOT_CATALOG_REPLIES[ordinal]
    } else {
        let summary = json!({
            "model": body["model"],
            "last_user": last_user.map(|user| bounded_diagnostic(user, 160)),
            "tool_count": body["tools"].as_array().map(Vec::len)
        });
        let mut auxiliary = probe.auxiliary.lock().unwrap();
        auxiliary.push(summary.clone());
        assert!(
            auxiliary.len() <= 4,
            "more than four auxiliary provider requests: {summary}"
        );
        "F1_CATALOG_AUXILIARY_OK"
    };
    let event = json!({
        "id": "f1-root-catalog",
        "object": "chat.completion.chunk",
        "choices": [{
            "index": 0,
            "delta": {"role": "assistant", "content": reply},
            "finish_reason": "stop"
        }]
    });
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .body(format!("data: {event}\n\ndata: [DONE]\n\n"))
}

#[actix_web::test]
async fn root_catalog_probe_counts_structured_titles_separately() {
    let probe = web::Data::new(RootCatalogProbe::default());
    let standard = json!({"conversation_excerpts": [
        {"role": "user", "text": ROOT_CATALOG_TASKS[0]}
    ]});
    let ultra = json!({"conversation_excerpts": [
        {"role": "user", "text": ROOT_CATALOG_TASKS[1]},
        {"role": "assistant", "text": ROOT_CATALOG_REPLIES[1]},
        {"role": "user", "text": ROOT_CATALOG_TASKS[2]}
    ]});
    let auxiliary = json!({
        "model": "catalog-root",
        "tools": [],
        "messages": [
            {"role": "system", "content": "Review auxiliary run context."},
            {"role": "user", "content": standard.to_string()}
        ]
    });
    // A historical marker followed by a different user input must not count
    // as the original Root request, even with a valid advisory at the end.
    let stale = json!({
        "model": "catalog-root",
        "tools": [],
        "messages": [
            {"role": "user", "content": ROOT_CATALOG_TASKS[1]},
            {"role": "user", "content": "Review auxiliary run context."},
            {"role": "user", "content": ROOT_CATALOG_OWNERSHIP}
        ]
    });
    for request in [&auxiliary, &auxiliary, &auxiliary, &stale] {
        let response = root_catalog_provider(web::Json(request.clone()), probe.clone()).await;
        assert!(response.status().is_success());
    }
    for evidence in [ultra, standard] {
        let messages = bamboo_engine::title_gen::build_title_messages(&evidence.to_string())
            .into_iter()
            .map(|message| json!({"role": message.role, "content": message.content}))
            .collect::<Vec<_>>();
        let request = json!({"model": "catalog-root", "tools": [], "messages": messages});
        let response = root_catalog_provider(web::Json(request), probe.clone()).await;
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        let frame = std::str::from_utf8(&body).unwrap().lines().next().unwrap();
        let event: Value = serde_json::from_str(frame.strip_prefix("data: ").unwrap()).unwrap();
        let reply = event["choices"][0]["delta"]["content"].as_str().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(reply).unwrap(),
            json!({"title": "Root Catalog Test"})
        );
    }
    assert_eq!(*probe.titles.lock().unwrap(), [1, 0]);
    assert_eq!(probe.auxiliary.lock().unwrap().len(), 4);
    assert!(probe.requests.lock().unwrap().is_empty());
}

async fn root_catalog_turn(
    client: &reqwest::Client,
    base: &str,
    data: &Path,
    probe: &web::Data<RootCatalogProbe>,
    host: &mut Host,
    session_id: &str,
    chat_body: Value,
    expected_replies: &[&str],
) -> bamboo_domain::Session {
    assert_eq!(chat_body["session_id"], session_id);
    let chat = client
        .post(format!("{base}/chat"))
        .json(&chat_body)
        .send()
        .await
        .unwrap();
    assert!(
        chat.status().is_success(),
        "catalog chat: {}",
        chat.text().await.unwrap()
    );
    let store = SessionStoreV2::for_test(data.to_path_buf()).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            assert!(host.0.try_wait().unwrap().is_none(), "actual Host exited");
            let current = store.load_session(session_id).await.unwrap();
            if let Some(root) = current {
                assert_ne!(
                    root.last_run_status().as_deref(),
                    Some("error"),
                    "Root: {:?}",
                    root.last_run_error()
                );
                let rows: Value = poll_sessions(client, base).await.unwrap();
                let settled = rows["sessions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|row| row["id"] == session_id && row["is_running"] == false);
                if settled && root.last_run_status().as_deref() == Some("completed") {
                    let replies: Vec<_> = root
                        .messages
                        .iter()
                        .filter(|message| {
                            message.role == bamboo_domain::Role::Assistant
                                && !message.content.is_empty()
                        })
                        .map(|message| message.content.clone())
                        .collect();
                    if replies.len() < expected_replies.len() {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        continue;
                    }
                    assert_eq!(
                        replies.iter().map(String::as_str).collect::<Vec<_>>(),
                        expected_replies,
                        "auxiliary provider requests: {:?}",
                        probe.auxiliary.lock().unwrap()
                    );
                    assert_eq!(
                        root.messages
                            .iter()
                            .filter(|message| message.role == bamboo_domain::Role::User)
                            .count(),
                        expected_replies.len()
                    );
                    assert!(root.messages.iter().all(|message| {
                        message.role != bamboo_domain::Role::Tool
                            && message.tool_calls.as_ref().is_none_or(Vec::is_empty)
                    }));
                    return root;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "bounded actual Root catalog turn; auxiliary provider requests: {:?}",
            probe.auxiliary.lock().unwrap()
        )
    })
}

async fn root_catalog_fixture() {
    let listener_admission = FIXTURE_LISTENER_ADMISSION.lock().await;
    let temp = tempfile::tempdir().unwrap();
    let root_dir = temp.path().canonicalize().unwrap();
    let data = root_dir.join("host");
    let workspace = root_dir.join("workspace");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();
    let projects = bamboo_projects::ProjectStore::open(&data).unwrap();
    let project = projects
        .create_with_project_path("root-catalog", None, workspace.to_string_lossy(), vec![])
        .unwrap();
    let probe = web::Data::new(RootCatalogProbe::default());
    let provider_probe = probe.clone();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(provider_probe.clone())
            .route(
                "/v1/chat/completions",
                web::post().to(root_catalog_provider),
            )
            .route(
                "/v1/models",
                web::get().to(|| async {
                    HttpResponse::Ok().json(json!({"data":[{"id":"catalog-root"}]}))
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
    std::fs::write(
        data.join("config.json"),
        serde_json::to_vec(&json!({
            "provider": "openai",
            "features": {"provider_model_ref": true},
            "providers": {"openai": {
                "api_key": "fixture",
                "base_url": provider_url,
                "model": "catalog-root"
            }},
            "defaults": {"chat": {"provider": "openai", "model": "catalog-root"}},
            "subagents": {
                "runtime": "actor",
                "executor": "bamboo_runtime",
                "max_concurrent": 1
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let (mut host, log_start) = start_with_static_dir(&data, port, None);
    let base = format!("http://127.0.0.1:{port}/api/v1");
    let client = fixture_http_client();
    actor_readiness::ready(
        &mut host.0,
        &client,
        Some(([127, 0, 0, 1], port).into()),
        &data,
        log_start,
        "scenario=root_catalog stage=initial",
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    drop(listener_admission);

    let standard = root_catalog_turn(
        &client,
        &base,
        &data,
        &probe,
        &mut host,
        "f1-standard-root",
        json!({
            "session_id": "f1-standard-root",
            "message": ROOT_CATALOG_TASKS[0],
            "model": "catalog-root",
            "provider": "openai",
            "model_ref": {"provider": "openai", "model": "catalog-root"},
            "reasoning_effort": "high",
            "thinking_mode": "standard",
            "permission_mode": "bypass",
            "workspace_path": workspace,
            "project_id": project.id
        }),
        &ROOT_CATALOG_REPLIES[..1],
    )
    .await;
    assert!(!standard.root_orchestration_only_enabled());
    let ultra_first = root_catalog_turn(
        &client,
        &base,
        &data,
        &probe,
        &mut host,
        "f1-ultra-root",
        json!({
            "session_id": "f1-ultra-root",
            "message": ROOT_CATALOG_TASKS[1],
            "model": "catalog-root",
            "provider": "openai",
            "model_ref": {"provider": "openai", "model": "catalog-root"},
            "reasoning_effort": "high",
            "thinking_mode": "ultra",
            "permission_mode": "bypass",
            "workspace_path": workspace,
            "project_id": project.id
        }),
        &ROOT_CATALOG_REPLIES[1..2],
    )
    .await;
    assert!(ultra_first.root_orchestration_only_enabled());
    assert!(ultra_first.root_tool_authority_revision > 0);
    let continuation = json!({
        "session_id": "f1-ultra-root",
        "message": ROOT_CATALOG_TASKS[2],
        "model": "catalog-root",
        "provider": "openai"
    });
    assert!(continuation.get("thinking_mode").is_none());
    assert!(continuation
        .get("root_orchestration_only_enabled")
        .is_none());
    let ultra_second = root_catalog_turn(
        &client,
        &base,
        &data,
        &probe,
        &mut host,
        "f1-ultra-root",
        continuation,
        &ROOT_CATALOG_REPLIES[1..],
    )
    .await;
    assert!(ultra_second.root_orchestration_only_enabled());
    assert_eq!(ultra_second.id, ultra_first.id);
    assert_eq!(ultra_second.created_at, ultra_first.created_at);
    assert_eq!(
        ultra_second.root_tool_authority_revision,
        ultra_first.root_tool_authority_revision
    );
    let requests = probe.requests.lock().unwrap().clone();
    let titles = probe.titles.lock().unwrap().clone();
    let auxiliary = probe.auxiliary.lock().unwrap().clone();
    assert_eq!(requests.len(), 3, "three actual Root provider requests");
    assert!(titles.len() <= 2, "at most one title per new Root");
    assert!(auxiliary.len() <= 4, "bounded auxiliary provider requests");
    assert!(requests
        .iter()
        .all(|request| request["model"] == "catalog-root"));
    for (index, request) in requests.iter().enumerate() {
        let ultra = index > 0;
        let messages = request["messages"].as_array().unwrap();
        let advice_count = messages
            .iter()
            .filter(|m| m["content"] == ROOT_CATALOG_OWNERSHIP)
            .count();
        assert_eq!(
            advice_count,
            usize::from(index == 1),
            "only the first Ultra request receives ownership advice"
        );
        if index == 1 {
            assert_eq!(messages.last().unwrap()["content"], ROOT_CATALOG_OWNERSHIP);
        }
        if index == 2 {
            assert!(messages
                .iter()
                .any(|m| m["role"] == "user" && m["content"] == ROOT_CATALOG_TASKS[1]));
            assert!(messages
                .iter()
                .any(|m| m["role"] == "assistant" && m["content"] == ROOT_CATALOG_REPLIES[1]));
        }
        let tools = request["tools"].as_array().unwrap();
        for shell_tool in ["exec_command", "write_stdin"] {
            assert!(tools
                .iter()
                .any(|tool| tool["function"]["name"] == shell_tool));
        }
        assert_eq!(
            request["reasoning_effort"],
            if ultra { "max" } else { "high" }
        );
        assert_eq!(
            request["messages"]
                .to_string()
                .contains("Use exec_command for authorized shell commands"),
            ultra
        );
    }
    let observed_counts: Vec<_> = requests
        .iter()
        .map(|request| {
            let tools = request["tools"].as_array().unwrap();
            let count = |name| {
                tools
                    .iter()
                    .filter(|tool| tool["function"]["name"] == name)
                    .count()
            };
            json!({
                "SubAgent": count("SubAgent"),
                "ask_agent": count("ask_agent"),
                "deploy_agent": count("deploy_agent"),
                "cluster": count("cluster")
            })
        })
        .collect();
    assert_eq!(
        observed_counts,
        [
            json!({"SubAgent": 1, "ask_agent": 0, "deploy_agent": 0, "cluster": 0}),
            json!({"SubAgent": 1, "ask_agent": 0, "deploy_agent": 0, "cluster": 0}),
            json!({"SubAgent": 1, "ask_agent": 0, "deploy_agent": 0, "cluster": 0})
        ]
    );
    // The Host created these Roots after `store` opened. Its in-memory index
    // does not reload across processes; reopen for this final assertion.
    let index_store = SessionStoreV2::for_test(data.clone()).await;
    let index = index_store.list_index_entries().await;
    assert_eq!(index.len(), 2, "two Root Sessions and no Child");
    assert!(index.iter().all(|row| row.parent_session_id.is_none()));
    let mut ids = index.iter().map(|row| row.id.as_str()).collect::<Vec<_>>();
    ids.sort_unstable();
    assert_eq!(ids.as_slice(), ["f1-standard-root", "f1-ultra-root"]);
    drop(index_store);

    host.0.kill().unwrap();
    host.0.wait().unwrap();
    drop(host);
    let cold_store = SessionStoreV2::for_test(data).await;
    let cold_standard = cold_store.expect_session("f1-standard-root").await;
    let cold_ultra = cold_store.expect_session("f1-ultra-root").await;
    assert!(cold_ultra
        .messages
        .iter()
        .all(|m| m.content != ROOT_CATALOG_OWNERSHIP));
    assert!(!cold_standard.root_orchestration_only_enabled());
    assert!(cold_ultra.root_orchestration_only_enabled());
    assert_eq!(cold_standard.id, standard.id);
    assert_eq!(cold_standard.created_at, standard.created_at);
    assert_eq!(cold_ultra.id, ultra_second.id);
    assert_eq!(cold_ultra.created_at, ultra_second.created_at);
    assert_eq!(
        cold_ultra.root_tool_authority_revision,
        ultra_first.root_tool_authority_revision
    );
    assert_eq!(
        serde_json::to_value(&cold_standard.messages).unwrap(),
        serde_json::to_value(&standard.messages).unwrap()
    );
    assert_eq!(
        serde_json::to_value(&cold_ultra.messages).unwrap(),
        serde_json::to_value(&ultra_second.messages).unwrap()
    );
    assert_eq!(
        cold_standard.last_run_status().as_deref(),
        Some("completed")
    );
    assert_eq!(cold_ultra.last_run_status().as_deref(), Some("completed"));
    eprintln!(
        "root-catalog native evidence: {}",
        json!({
            "issue": 1455,
            "provider_rounds": requests.len(),
            "title_provider_rounds": titles.len(),
            "auxiliary_provider_rounds": auxiliary.len(),
            "auxiliary_diagnostics": auxiliary,
            "catalog_counts": observed_counts,
            "root_count": index.len(),
            "child_count": 0,
            "cold_ultra_revision": cold_ultra.root_tool_authority_revision,
            "host_killed_and_waited": true
        })
    );
    provider_handle.stop(false).await;
}

#[actix_web::test]
async fn actual_root_catalog_uses_single_subagent_facade_and_preserves_ultra_continuation() {
    Box::pin(root_catalog_fixture()).await;
}

const MESSAGE_ONLY_TASK: &str = "Report one bounded plain answer for the F2 assignment. Return F2_CHILD_COMPLETED and stop. Do not use tools or create another agent.";
const MESSAGE_ONLY_CALL: &str = "f2-message-only";

// Opt-in only: the ordinary native test never waits for a browser. All signals
// are local files, while the browser observes only actual Host HTTP/WS traffic.
struct ActorBrowserFixture {
    info: PathBuf,
    static_dir: PathBuf,
    host_log: Option<PathBuf>,
}
impl ActorBrowserFixture {
    fn from_env() -> Self {
        let info = PathBuf::from(
            std::env::var_os("BAMBOO_ACTOR_BROWSER_INFO")
                .expect("set BAMBOO_ACTOR_BROWSER_INFO to a fresh absolute JSON path"),
        );
        let static_dir = PathBuf::from(
            std::env::var_os("BAMBOO_ACTOR_BROWSER_STATIC_DIR")
                .expect("set BAMBOO_ACTOR_BROWSER_STATIC_DIR to the built Lotus dist"),
        );
        assert!(info.is_absolute() && static_dir.is_absolute());
        assert!(
            static_dir.join("index.html").is_file(),
            "built Lotus index.html"
        );
        for phase in [
            "release",
            "completed",
            "restart",
            "restarted",
            "done",
            "native",
            "cleanup.jsonl",
        ] {
            assert!(
                !info.with_extension(phase).exists(),
                "fresh rendezvous {phase}"
            );
        }
        assert!(!info.exists(), "fresh rendezvous info");
        Self {
            info,
            static_dir,
            host_log: None,
        }
    }
    fn write(&self, path: &Path, value: Value) {
        let pending = path.with_extension("pending");
        std::fs::write(&pending, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
        std::fs::rename(pending, path).unwrap();
    }
    fn phase(&self, phase: &str, value: Value) {
        self.write(&self.info.with_extension(phase), value);
    }
    async fn wait(&self, phase: &str, host: &mut Host) -> Value {
        tokio::time::timeout(Duration::from_secs(120), async {
            loop {
                assert!(
                    host.0.try_wait().unwrap().is_none(),
                    "actual Host exited at {phase}"
                );
                if let Ok(bytes) = std::fs::read(self.info.with_extension("done")) {
                    let done: Value = serde_json::from_slice(&bytes).unwrap();
                    assert_eq!(done["pass"], true, "browser failed: {done}");
                }
                if let Ok(bytes) = std::fs::read(self.info.with_extension(phase)) {
                    return serde_json::from_slice(&bytes).unwrap();
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("bounded browser rendezvous timed out: {phase}"))
    }
}
impl Drop for ActorBrowserFixture {
    fn drop(&mut self) {
        // Preserve only bounded diagnostics. Config/provider requests and the
        // generated fake credential are deliberately not exported.
        if let Some(path) = &self.host_log {
            if let Ok(bytes) = std::fs::read(path) {
                let _ = std::fs::write(
                    self.info.with_extension("host.log"),
                    &bytes[bytes.len().saturating_sub(64 * 1024)..],
                );
            }
        }
    }
}

struct MessageOnlyProbe {
    browser: bool,
    data: PathBuf,
    root_calls: AtomicUsize,
    progress_calls: AtomicUsize,
    outcome_calls: AtomicUsize,
    child_calls: AtomicUsize,
    child_ready: AtomicBool,
    release_child: AtomicBool,
    wake: tokio::sync::Notify,
    requests: Mutex<Vec<Value>>,
}

async fn message_only_provider(
    body: web::Json<Value>,
    probe: web::Data<MessageOnlyProbe>,
) -> HttpResponse {
    let body = body.into_inner();
    probe.requests.lock().unwrap().push(body.clone());
    let (delta, finish) = if body["model"] == "plain-child" {
        assert_eq!(probe.child_calls.fetch_add(1, Ordering::SeqCst), 0);
        assert!(body["tools"].is_null() || body["tools"].as_array().is_some_and(Vec::is_empty));
        probe.child_ready.store(true, Ordering::SeqCst);
        tokio::time::timeout(
            Duration::from_secs(if probe.browser { 150 } else { 60 }),
            async {
                loop {
                    let wake = probe.wake.notified();
                    if probe.release_child.load(Ordering::SeqCst) {
                        break;
                    }
                    wake.await;
                }
            },
        )
        .await
        .expect("bounded actual Child provider response gate");
        (json!({"content":"F2_CHILD_COMPLETED"}), "stop")
    } else if body["model"] == "plain-root" && body["tools"].to_string().contains("SubAgent") {
        let round = probe.root_calls.fetch_add(1, Ordering::SeqCst);
        if round == 0 {
            let schema = &body["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|tool| tool["function"]["name"] == "SubAgent")
                .unwrap()["function"]["parameters"];
            assert!(schema["properties"]["message"].is_object());
            assert!(schema["properties"].get("action").is_none());
            assert!(schema["required"]
                .as_array()
                .is_none_or(|r| r.iter().all(|field| field == "message")));
            (
                json!({"tool_calls":[{"index":0,"id":MESSAGE_ONLY_CALL,"type":"function",
                    "function":{"name":"SubAgent","arguments":json!({"message":MESSAGE_ONLY_TASK}).to_string()}}]}),
                "tool_calls",
            )
        } else {
            let results: Vec<_> = body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|m| m["role"] == "tool" && m["tool_call_id"] == MESSAGE_ONLY_CALL)
                .collect();
            assert_eq!(results.len(), 1, "actual SubAgent Tool result reached Root");
            let result: Value =
                serde_json::from_str(results[0]["content"].as_str().unwrap()).unwrap();
            assert_eq!(result["observed_status"], "running_in_background");
            assert_eq!(result.as_object().unwrap().len(), 5);
            let child_id = result["actor_id"].as_str().unwrap();
            assert!(!child_id.is_empty() && child_id != "plain-root");
            let store = SessionStoreV2::for_test(probe.data.clone()).await;
            let root = store.expect_session("plain-root").await;
            let selected_child = store.expect_session(child_id).await;
            assert_eq!(result["model"], json!(selected_child.model));
            assert_eq!(result["model_ref"], json!(selected_child.model_ref));
            assert_eq!(
                result["reasoning_effort"],
                json!(selected_child.reasoning_effort)
            );
            let provider_outcomes = message_only_child_outcome(&root).map_or(0, |(message, _)| {
                body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|m| m["role"] == "user" && m["content"] == message.content)
                    .count()
            });
            assert!(provider_outcomes <= 1);
            if provider_outcomes == 1 {
                // Provider text alone is not authority: bind it to the unique
                // admitted canonical ChildOutcome and its committed SDK seal.
                let child = store.expect_session(child_id).await;
                let actor = store.inspect_actor(child_id).await.unwrap();
                assert_message_only_child_outcome(&root, &child, &actor.activation.unwrap().run_id);
                assert_eq!(probe.outcome_calls.fetch_add(1, Ordering::SeqCst), 0);
                (json!({"content":"F2_ROOT_CHILD_RESULT_DONE"}), "stop")
            } else {
                assert_eq!(probe.outcome_calls.load(Ordering::SeqCst), 0);
                assert_eq!(probe.progress_calls.fetch_add(1, Ordering::SeqCst), 0);
                (json!({"content":"F2_ROOT_DELEGATION_DONE"}), "stop")
            }
        }
    } else {
        (json!({"content":"auxiliary"}), "stop")
    };
    let mut event = json!({"id":"f2-message-only","object":"chat.completion.chunk",
        "choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
    if body["model"] == "plain-child" {
        event["usage"] = json!({
            "prompt_tokens": 41,
            "completion_tokens": 7,
            "total_tokens": 48,
            "prompt_tokens_details": { "cached_tokens": 0 }
        });
    }
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .body(format!("data: {event}\n\ndata: [DONE]\n\n"))
}

fn message_only_child_outcome(
    root: &bamboo_domain::Session,
) -> Option<(
    &bamboo_domain::Message,
    bamboo_domain::SessionMessageEnvelope,
)> {
    let outcomes: Vec<_> = root
        .messages
        .iter()
        .filter_map(|message| {
            let marker = message.metadata.as_ref()?.get("session_message")?;
            let envelope: bamboo_domain::SessionMessageEnvelope =
                serde_json::from_value(marker.clone()).unwrap();
            (envelope.kind == bamboo_domain::SessionMessageKind::ChildOutcome)
                .then_some((message, envelope))
        })
        .collect();
    assert!(
        outcomes.len() <= 1,
        "one canonical ChildOutcome, no duplicate delivery"
    );
    outcomes.into_iter().next()
}

fn assert_message_only_child_outcome(
    root: &bamboo_domain::Session,
    child: &bamboo_domain::Session,
    run_id: &str,
) {
    let (message, envelope) = message_only_child_outcome(root).expect("canonical ChildOutcome");
    assert!(matches!(
        &envelope.source,
        bamboo_domain::SessionMessageSource::Runtime { subsystem }
            if subsystem == "child_completion_coordinator"
    ));
    assert_eq!(envelope.target_session_id, root.id);
    assert!(bamboo_domain::is_matching_session_message(
        message, &envelope
    ));
    assert!(root
        .session_inbox_admission()
        .unwrap()
        .contains(&envelope.id));
    let bamboo_domain::SessionMessageBody::ChildOutcome(outcome) = &envelope.body else {
        panic!("typed ChildOutcome body required");
    };
    assert_eq!(outcome.child_session_id, child.id);
    assert_eq!(outcome.status, "completed");
    // The projected answer remains plain text and has no invented report outcome.
    assert!(outcome.result.is_none());
    assert!(outcome.error.is_none());
    let projection: Value = serde_json::from_str(
        message
            .content
            .split_once("\n\nChild typed result:\n")
            .unwrap()
            .1
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(projection["view"], "typed_result");
    assert_eq!(projection["version"], 1);
    assert_eq!(projection["available"], true);
    assert_eq!(projection["format"], "unstructured");
    assert_eq!(projection["child_text"], "F2_CHILD_COMPLETED");
    assert!(projection.get("child_report").is_none());
    assert_eq!(
        projection["host_observation"]["last_run_status"],
        "completed"
    );
    assert_eq!(child.parent_session_id.as_deref(), Some(root.id.as_str()));
    assert_eq!(child.root_session_id, root.id);
    assert_message_only_completion_source(child, run_id);
    let source: bamboo_engine::execution::ChildCompletionSource =
        serde_json::from_str(&child.metadata["runtime.child_completion_source_v1"]).unwrap();
    let metadata = message.metadata.as_ref().unwrap();
    assert_eq!(metadata["runtime_kind"], "child_completion_resume");
    assert_eq!(metadata["child_session_id"], child.id);
    assert_eq!(metadata["child_status"], "completed");
    assert_eq!(metadata["child_final_response_included"], true);
    assert_eq!(metadata["child_typed_result_included"], true);
    use sha2::{Digest, Sha256};
    assert_eq!(
        metadata["child_completion_source_sha256"],
        hex::encode(Sha256::digest(serde_json::to_vec(&source).unwrap()))
    );
}

fn message_only_root_result(root: &bamboo_domain::Session, completed: bool) -> Value {
    let calls: Vec<_> = root
        .messages
        .iter()
        .filter(|m| m.role == bamboo_domain::Role::Assistant)
        .flat_map(|m| m.tool_calls.iter().flatten())
        .collect();
    assert_eq!(calls.len(), 1, "one actual Root call, no direct task tools");
    assert_eq!(calls[0].id, MESSAGE_ONLY_CALL);
    assert_eq!(calls[0].function.name, "SubAgent");
    let args: Value = serde_json::from_str(&calls[0].function.arguments).unwrap();
    assert_eq!(args, json!({"message":MESSAGE_ONLY_TASK}));
    assert_eq!(
        args.as_object().unwrap().len(),
        1,
        "only message is supplied"
    );
    let results: Vec<_> = root
        .messages
        .iter()
        .filter(|m| m.role == bamboo_domain::Role::Tool)
        .collect();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].tool_call_id.as_deref(), Some(MESSAGE_ONLY_CALL));
    assert_eq!(results[0].tool_success, Some(true));
    let result: Value = serde_json::from_str(&results[0].content).unwrap();
    assert_eq!(result["observed_status"], "running_in_background");
    assert_eq!(result.as_object().unwrap().len(), 5);
    assert!(result["actor_id"]
        .as_str()
        .is_some_and(|id| !id.is_empty() && id != root.id));
    let replies: Vec<_> = root
        .messages
        .iter()
        .filter(|m| m.role == bamboo_domain::Role::Assistant && !m.content.is_empty())
        .map(|m| m.content.as_str())
        .collect();
    if completed {
        // The first no-tool candidate establishes the implicit Child wait.
        // pipeline's orphan-Child gate does not commit that candidate; only a
        // later inherited wait may retain an intermediate assistant message.
        assert_eq!(replies, ["F2_ROOT_CHILD_RESULT_DONE"]);
        assert!(message_only_child_outcome(root).is_some());
    } else {
        assert!(replies.is_empty());
        assert!(message_only_child_outcome(root).is_none());
    }
    result
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MessageOnlyExecution {
    LegacyWorker,
    Tokio,
}
impl MessageOnlyExecution {
    fn as_str(self) -> &'static str {
        match self {
            Self::LegacyWorker => "worker",
            Self::Tokio => "tokio",
        }
    }
}

fn assert_no_message_only_broker_artifacts(data: &Path) {
    for path in ["broker", "broker.json", "subagents"] {
        assert!(
            !data.join(path).exists(),
            "native Tokio execution must not create {path}"
        );
    }
}

fn assert_message_only_tokio_observation(
    session: &bamboo_domain::Session,
    run_id: &str,
    state: &str,
) -> Option<uuid::Uuid> {
    assert_eq!(session.metadata["runtime.local_task.state"], state);
    assert_eq!(session.metadata["runtime.local_task.run_id"], run_id);
    assert_eq!(
        session.metadata["runtime.local_task.child_birth"],
        session.created_at.to_rfc3339()
    );
    let observed_at =
        chrono::DateTime::parse_from_rfc3339(&session.metadata["runtime.local_task.observed_at"])
            .unwrap();
    assert!(observed_at >= session.created_at);
    assert!(!session.metadata.contains_key("runtime.local_task.reason"));
    match state {
        "running" => {
            assert!(
                !session.metadata.contains_key("runtime.local_task.instance"),
                "running must not inherit an old execution's stop proof"
            );
            None
        }
        "stopped" => {
            let instance = uuid::Uuid::parse_str(&session.metadata["runtime.local_task.instance"])
                .expect("actual joined Tokio task must have a stop instance");
            assert!(!instance.is_nil());
            Some(instance)
        }
        _ => panic!("unexpected message-only Tokio observation"),
    }
}

fn assert_message_only_completion_source(session: &bamboo_domain::Session, run_id: &str) {
    let source: bamboo_engine::execution::ChildCompletionSource =
        serde_json::from_str(&session.metadata["runtime.child_completion_source_v1"])
            .expect("accepted SDK completion must publish a source, not a pending envelope");
    assert_eq!(source.activation_run_id, run_id);
    assert_eq!(source.child_session_id, session.id);
    assert_eq!(source.child_created_at, session.created_at);
    assert_eq!(source.parent_session_id, "plain-root");
    assert_eq!(source.project_id, session.project_id_meta());
    assert_eq!(source.status, "completed");
    assert!(source.error_sha256.is_none());
    let binding = bamboo_domain::ChildContextBinding::from_session(session)
        .unwrap()
        .unwrap();
    assert_eq!(source.assignment_sha256, Some(binding.assignment_sha256));
    let answer = session.messages.last().unwrap();
    assert_eq!(answer.role, bamboo_domain::Role::Assistant);
    assert_eq!(answer.content, "F2_CHILD_COMPLETED");
    assert_eq!(
        source.result_message_id.as_deref(),
        Some(answer.id.as_str())
    );
    let last_assistant = source.last_assistant.unwrap();
    assert_eq!(last_assistant.message_id, answer.id);
    use sha2::{Digest, Sha256};
    assert_eq!(
        last_assistant.message_sha256,
        hex::encode(Sha256::digest(serde_json::to_vec(answer).unwrap()))
    );
    let users: Vec<_> = session
        .messages
        .iter()
        .filter(|message| message.role == bamboo_domain::Role::User)
        .collect();
    assert_eq!(
        source.input_sha256,
        hex::encode(Sha256::digest(serde_json::to_vec(&users).unwrap()))
    );
}

async fn message_only_fixture(
    browser: Option<ActorBrowserFixture>,
    execution: MessageOnlyExecution,
) {
    let listener_admission = FIXTURE_LISTENER_ADMISSION.lock().await;
    let temp = tempfile::tempdir().unwrap();
    // Drop the log receipt guard before the temporary fixture data disappears.
    let mut browser = browser;
    let root = temp.path().canonicalize().unwrap();
    let data = root.join("host");
    let workspace = root.join("workspace");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();
    let projects = bamboo_projects::ProjectStore::open(&data).unwrap();
    let project = projects
        .create_with_project_path("message-only", None, workspace.to_string_lossy(), vec![])
        .unwrap();
    let agents = projects.paths().project_home(&project.id).join("agents");
    std::fs::create_dir_all(&agents).unwrap();
    std::fs::write(agents.join("worker.md"), "---\nschema_version: 1\nname: worker\ndescription: One bounded plain reply\nmodel_hint: openai:plain-child\ntools:\n  deny: [Bash, Read, Glob, Edit, Write]\n---\nDo not use tools; return one plain answer and stop.\n").unwrap();
    let probe = web::Data::new(MessageOnlyProbe {
        browser: browser.is_some(),
        data: data.clone(),
        root_calls: AtomicUsize::new(0),
        progress_calls: AtomicUsize::new(0),
        outcome_calls: AtomicUsize::new(0),
        child_calls: AtomicUsize::new(0),
        child_ready: AtomicBool::new(false),
        release_child: AtomicBool::new(false),
        wake: Default::default(),
        requests: Mutex::new(vec![]),
    });
    let server_probe = probe.clone();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(server_probe.clone())
            .route(
                "/v1/chat/completions",
                web::post().to(message_only_provider),
            )
            .route(
                "/v1/models",
                web::get().to(|| async {
                    HttpResponse::Ok()
                        .json(json!({"data":[{"id":"plain-root"},{"id":"plain-child"}]}))
                }),
            )
    })
    .workers(1)
    .bind(("127.0.0.1", 0))
    .unwrap();
    let provider_url = format!("http://{}/v1", server.addrs()[0]);
    let running = server.run();
    let handle = running.handle();
    actix_web::rt::spawn(running);
    let mut subagents = json!({"runtime":"actor","executor":"bamboo_runtime","max_concurrent":1});
    if execution == MessageOnlyExecution::LegacyWorker {
        subagents["worker_bin"] = json!(env!("CARGO_BIN_EXE_bamboo"));
        subagents["worker_args"] = json!(["subagent-worker"]);
    } else {
        assert!(subagents.get("worker_bin").is_none());
        assert!(subagents.get("worker_args").is_none());
    }
    // This fixture needs a genuinely tool-free Child. The role's native
    // deny list does not cover the independent Host messaging channel.
    std::fs::write(data.join("config.json"), serde_json::to_vec(&json!({"provider":"openai","tools":{"disabled":["session_message"]},"features":{"provider_model_ref":true},"providers":{"openai":{"api_key":format!("fixture-{}", uuid::Uuid::new_v4()),"base_url":provider_url,"model":"plain-root","runtime_models":["plain-root","plain-child"]}},"defaults":{"chat":{"provider":"openai","model":"plain-root"}},"subagents":subagents})).unwrap()).unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let (mut host, log_start) = start_with_static_dir(
        &data,
        port,
        browser.as_ref().map(|b| b.static_dir.as_path()),
    );
    host.record_cleanup(
        "initial_host",
        browser
            .as_ref()
            .map(|b| b.info.with_extension("cleanup.jsonl")),
    );
    let initial_host_pid = host.0.id();
    let base = format!("http://127.0.0.1:{port}/api/v1");
    let client = if browser.is_some() {
        fixture_http_client()
    } else {
        reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap()
    };
    actor_readiness::ready(
        &mut host.0,
        &client,
        Some(([127, 0, 0, 1], port).into()),
        &data,
        log_start,
        &format!(
            "scenario=message_only execution={execution:?} browser={} stage=initial",
            browser.is_some()
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    // Arm the browser archive only after health. On startup failure the
    // scoped receipt above already captured this launch's bounded log.
    if let Some(browser) = &mut browser {
        browser.host_log = Some(data.join("host.log"));
    }
    drop(listener_admission);
    let chat = client.post(format!("{base}/chat")).json(&json!({"session_id":"plain-root","message":"Delegate one bounded assignment and report that it was delegated. The Child performs it.","model":"plain-root","provider":"openai","model_ref":{"provider":"openai","model":"plain-root"},"thinking_mode":"ultra","permission_mode":"bypass","workspace_path":workspace,"project_id":project.id})).send().await.unwrap();
    assert!(
        chat.status().is_success(),
        "chat: {}",
        chat.text().await.unwrap()
    );
    let store = SessionStoreV2::for_test(data.clone()).await;
    let parent = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            assert!(host.0.try_wait().unwrap().is_none(), "actual Host exited");
            let parent = store.expect_session("plain-root").await;
            let rows: Value = poll_sessions(&client, &base).await.unwrap();
            let settled = rows["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["id"] == "plain-root" && r["is_running"] == false);
            if settled
                && parent.last_run_status().as_deref() == Some("suspended")
                && parent
                    .agent_runtime_state
                    .as_ref()
                    .is_some_and(|state| state.waiting_for_children.is_some())
                && probe.child_ready.load(Ordering::SeqCst)
            {
                break parent;
            }
            assert_ne!(
                parent.last_run_status().as_deref(),
                Some("error"),
                "Root: {:?}",
                parent.last_run_error()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let parent = parent.unwrap_or_else(|_| {
        panic!(
            "message-only held-cut timeout: root_calls={}, child_calls={}, child_ready={}",
            probe.root_calls.load(Ordering::SeqCst),
            probe.child_calls.load(Ordering::SeqCst),
            probe.child_ready.load(Ordering::SeqCst)
        )
    });
    let result = message_only_root_result(&parent, false);
    // A real second provider round reached the initial orphan-Child gate, but
    // its final candidate is absent from the canonical transcript at this cut.
    assert_eq!(probe.progress_calls.load(Ordering::SeqCst), 1);
    assert_eq!(probe.root_calls.load(Ordering::SeqCst), 2);
    assert_eq!(probe.outcome_calls.load(Ordering::SeqCst), 0);
    let id = result["actor_id"].as_str().unwrap().to_owned();
    let wait = parent
        .agent_runtime_state
        .as_ref()
        .unwrap()
        .waiting_for_children
        .as_ref()
        .unwrap();
    assert_eq!(wait.child_session_ids.as_slice(), std::slice::from_ref(&id));
    assert_eq!(wait.registered_by_tool_call_id, None);
    drop(store);
    let store = SessionStoreV2::for_test(data.clone()).await;
    let before = store.expect_session(&id).await;
    assert_eq!(result["model"], json!(before.model));
    assert_eq!(result["model_ref"], json!(before.model_ref));
    assert_eq!(result["reasoning_effort"], json!(before.reasoning_effort));
    assert_eq!(before.parent_session_id.as_deref(), Some("plain-root"));
    assert_eq!(before.root_session_id, "plain-root");
    assert_eq!(before.spawn_depth, 1);
    assert_eq!(
        before.project_id_meta().as_deref(),
        Some(project.id.as_str())
    );
    assert_eq!(before.workspace.as_deref(), workspace.to_str());
    let binding: Value = serde_json::from_str(&before.metadata["child.named_profile.v1"]).unwrap();
    assert_eq!(binding["name"], "worker");
    assert_eq!(binding["source"], "project");
    // A custom worker must retain all of its framed instructions, even
    // when the caller sent nothing but a natural-language message.
    assert!(!before.metadata.contains_key("child.chat_opening"));
    assert!(!before.metadata["base_system_prompt"].contains("subagent-chat.v3"));
    assert_eq!(binding["project_id"], project.id.as_str());
    assert_eq!(binding["child_id"], id);
    assert_eq!(binding["parent_id"], "plain-root");
    assert_eq!(binding["root_id"], "plain-root");
    assert_eq!(binding["model"], "plain-child");
    assert_eq!(binding["tools"], json!([]));
    let child_requests: Vec<_> = probe
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["model"] == "plain-child")
        .cloned()
        .collect();
    assert_eq!(child_requests.len(), 1);
    let users: Vec<_> = before
        .messages
        .iter()
        .filter(|m| m.role == bamboo_domain::Role::User)
        .collect();
    assert_eq!(users.len(), 1);
    let assignment = users[0];
    let context = bamboo_domain::ChildContextBinding::from_session(&before)
        .unwrap()
        .unwrap();
    assert_eq!(assignment.content, context.payload.required_assignment);
    let brief = assignment
        .content
        .split_once("<task-brief>\n")
        .unwrap()
        .1
        .split_once("\n</task-brief>")
        .unwrap()
        .0;
    let fields: Value = serde_json::from_str(brief).unwrap();
    assert_eq!(fields["task_brief"], MESSAGE_ONLY_TASK);
    assert!(fields["objective"].as_str().is_some_and(|objective| {
        !objective.trim().is_empty() && objective != MESSAGE_ONLY_TASK
    }));
    assert_eq!(assignment.content.matches(MESSAGE_ONLY_TASK).count(), 1);
    assert!(!before
        .messages
        .iter()
        .any(|m| m.role == bamboo_domain::Role::Assistant));
    let provider_assignment: Vec<_> = child_requests[0]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| {
            m["role"] == "user" && m["content"].as_str().unwrap().contains(MESSAGE_ONLY_TASK)
        })
        .collect();
    assert_eq!(provider_assignment.len(), 1);
    assert_eq!(
        provider_assignment[0]["content"].as_str(),
        Some(assignment.content.as_str())
    );
    assert!(
        child_requests[0]["tools"].is_null()
            || child_requests[0]["tools"]
                .as_array()
                .is_some_and(Vec::is_empty)
    );
    let running = store.inspect_actor(&id).await.unwrap();
    assert_eq!(running.actor.actor_id, id);
    assert_eq!(running.actor.session_created_at, before.created_at);
    assert_eq!(running.actor.current_attempt, 1);
    let activation = running.activation.unwrap();
    assert_eq!(activation.status, ActorActivationStatus::Running);
    let runs = match execution {
        MessageOnlyExecution::LegacyWorker => {
            assert_eq!(
                activation.placement_ref.as_ref().unwrap().class,
                bamboo_domain::ActorPlacementClass::Local
            );
            let runs = claimed_required_runs(&data);
            assert_eq!(
                runs.len(),
                1,
                "one actual local worker Run before provider release"
            );
            assert_eq!(
                runs[0].2.activation_run_id.as_deref(),
                Some(activation.run_id.as_str())
            );
            let logical = runs[0].2.logical_session.as_ref().unwrap();
            assert_eq!(logical.session_id, id);
            assert_eq!(
                logical.creation.as_ref().unwrap().created_at,
                before.created_at
            );
            runs
        }
        MessageOnlyExecution::Tokio => {
            assert!(activation.placement_ref.is_none());
            assert_no_message_only_broker_artifacts(&data);
            assert_message_only_tokio_observation(&before, &activation.run_id, "running");
            // No broker directory means there can be no claimed Worker Run.
            // Network non-use is separately observed by the assembly probe.
            Vec::new()
        }
    };
    if let Some(browser) = &browser {
        browser.write(&browser.info, json!({
            "schema_version":1, "execution_kind":execution.as_str(),
            "origin":format!("http://127.0.0.1:{port}"), "api":base,
            "root_id":"plain-root", "child_id":id, "activation_id":activation.activation_id,
            "attempt":1, "release":browser.info.with_extension("release"),
            "completed":browser.info.with_extension("completed"), "restart":browser.info.with_extension("restart"),
            "restarted":browser.info.with_extension("restarted"), "done":browser.info.with_extension("done"),
            "native":browser.info.with_extension("native"), "cleanup":browser.info.with_extension("cleanup.jsonl"),
            "host_pid":initial_host_pid
        }));
        assert_eq!(browser.wait("release", &mut host).await["release"], true);
    }
    probe.release_child.store(true, Ordering::SeqCst);
    probe.wake.notify_waiters();
    let (completed, parent_completed) =
        bamboo_infrastructure::test_support::within_secs(60, async {
            loop {
                assert!(host.0.try_wait().unwrap().is_none(), "actual Host exited");
                let child = store.expect_session(&id).await;
                let parent = store.expect_session("plain-root").await;
                assert_ne!(
                    child.last_run_status().as_deref(),
                    Some("error"),
                    "Child: {:?}",
                    child.last_run_error()
                );
                assert_ne!(
                    parent.last_run_status().as_deref(),
                    Some("error"),
                    "Root: {:?}",
                    parent.last_run_error()
                );
                let actor = store.inspect_actor(&id).await.unwrap();
                let rows: Value = poll_sessions(&client, &base).await.unwrap();
                let settled = [id.as_str(), "plain-root"].iter().all(|target| {
                    rows["sessions"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|row| row["id"] == *target && row["is_running"] == false)
                });
                if settled
                    && child.last_run_status().as_deref() == Some("completed")
                    && actor.activation.as_ref().unwrap().status == ActorActivationStatus::Succeeded
                    && parent.last_run_status().as_deref() == Some("completed")
                    && parent.messages.iter().any(|message| {
                        message.role == bamboo_domain::Role::Assistant
                            && message.content == "F2_ROOT_CHILD_RESULT_DONE"
                    })
                {
                    assert_eq!(probe.outcome_calls.load(Ordering::SeqCst), 1);
                    assert_message_only_child_outcome(&parent, &child, &activation.run_id);
                    assert_eq!(actor.actor.current_attempt, 1);
                    assert_eq!(actor.activation.as_ref().unwrap().run_id, activation.run_id);
                    if execution == MessageOnlyExecution::Tokio {
                        assert!(actor.activation.as_ref().unwrap().placement_ref.is_none());
                        assert_no_message_only_broker_artifacts(&data);
                        assert_message_only_tokio_observation(
                            &child,
                            &activation.run_id,
                            "stopped",
                        );
                        assert_message_only_completion_source(&child, &activation.run_id);
                    }
                    break (child, parent);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
    assert_eq!(message_only_root_result(&parent_completed, true), result);
    let progress_calls = probe.progress_calls.load(Ordering::SeqCst);
    assert_eq!(progress_calls, 1);
    assert_eq!(probe.outcome_calls.load(Ordering::SeqCst), 1);
    assert_eq!(probe.root_calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        parent_completed
            .messages
            .iter()
            .filter(|message| {
                message.role == bamboo_domain::Role::Assistant
                    && message.content == "F2_ROOT_DELEGATION_DONE"
            })
            .count(),
        0,
        "initial implicit-wait candidate must never become a canonical reply"
    );
    assert_eq!(probe.child_calls.load(Ordering::SeqCst), 1);
    let index_store = SessionStoreV2::for_test(data.clone()).await;
    let indexed: Vec<_> = index_store
        .list_index_entries()
        .await
        .into_iter()
        .filter(|row| row.parent_session_id.as_deref() == Some("plain-root"))
        .map(|row| row.id)
        .collect();
    assert_eq!(indexed.as_slice(), std::slice::from_ref(&id));
    let answers: Vec<_> = completed
        .messages
        .iter()
        .filter(|m| m.role == bamboo_domain::Role::Assistant)
        .collect();
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].content, "F2_CHILD_COMPLETED");
    assert!(answers[0].tool_calls.as_ref().is_none_or(Vec::is_empty));
    assert_eq!(completed.messages.len(), before.messages.len() + 1);
    assert_eq!(
        serde_json::to_value(&completed.messages[..before.messages.len()]).unwrap(),
        serde_json::to_value(&before.messages).unwrap()
    );
    if let Some(browser) = &browser {
        // `runs` was captured while the provider was held. Claimed Maildir
        // entries may be ACKed after completion, so this is not a lifetime total.
        browser.phase(
            "completed",
            json!({"completed":true, "execution_kind":execution.as_str(), "held_cut_runs":runs.len(),
            "root_provider_calls":probe.root_calls.load(Ordering::SeqCst),
            "root_progress_calls":probe.progress_calls.load(Ordering::SeqCst),
            "root_outcome_calls":probe.outcome_calls.load(Ordering::SeqCst),
            "child_provider_calls":probe.child_calls.load(Ordering::SeqCst),
            "host_pid":initial_host_pid, "actor_id":id,
            "activation_id":activation.activation_id, "attempt":1}),
        );
        assert_eq!(browser.wait("restart", &mut host).await["restart"], true);
    }
    let restart_admission = if browser.is_some() {
        Some(FIXTURE_LISTENER_ADMISSION.lock().await)
    } else {
        None
    };
    let (killed, waited) = host.kill_and_wait("completed_before_cold_reopen");
    killed.unwrap();
    waited.unwrap();
    drop(host); // Confirmed kill/wait precedes the cold Store reopen.
    drop(index_store);
    drop(store);
    let cold_store = SessionStoreV2::for_test(data.clone()).await;
    let cold = cold_store.expect_session(&id).await;
    let cold_root = cold_store.expect_session("plain-root").await;
    assert_eq!(cold.id, before.id);
    assert_eq!(cold.created_at, before.created_at);
    assert_eq!(cold.parent_session_id, before.parent_session_id);
    assert_eq!(cold.root_session_id, before.root_session_id);
    assert_eq!(cold.spawn_depth, before.spawn_depth);
    assert_eq!(cold.project_id_meta(), before.project_id_meta());
    assert_eq!(cold.workspace, before.workspace);
    assert_eq!(cold.model_ref, before.model_ref);
    assert_eq!(
        cold.metadata["child.named_profile.v1"],
        before.metadata["child.named_profile.v1"]
    );
    assert_eq!(
        serde_json::to_value(&cold.messages).unwrap(),
        serde_json::to_value(&completed.messages).unwrap()
    );
    assert_eq!(
        serde_json::to_value(&cold_root.messages).unwrap(),
        serde_json::to_value(&parent_completed.messages).unwrap()
    );
    assert_eq!(message_only_root_result(&cold_root, true), result);
    assert_message_only_child_outcome(&cold_root, &cold, &activation.run_id);
    assert_eq!(cold.last_run_status().as_deref(), Some("completed"));
    assert_eq!(cold_root.last_run_status().as_deref(), Some("completed"));
    let cold_actor = cold_store.inspect_actor(&id).await.unwrap();
    assert_eq!(
        cold_actor.activation.as_ref().unwrap().status,
        ActorActivationStatus::Succeeded
    );
    assert_eq!(cold_actor.actor.current_attempt, 1);
    assert_eq!(
        cold_actor.activation.as_ref().unwrap().run_id,
        activation.run_id
    );
    if execution == MessageOnlyExecution::Tokio {
        assert!(cold_actor
            .activation
            .as_ref()
            .unwrap()
            .placement_ref
            .is_none());
        assert_no_message_only_broker_artifacts(&data);
        assert_eq!(
            assert_message_only_tokio_observation(&cold, &activation.run_id, "stopped"),
            assert_message_only_tokio_observation(&completed, &activation.run_id, "stopped")
        );
        assert_message_only_completion_source(&cold, &activation.run_id);
        assert_eq!(
            cold.metadata["runtime.child_completion_source_v1"],
            completed.metadata["runtime.child_completion_source_v1"]
        );
        if browser.is_none() {
            let prompt_usage = cold
                .token_usage
                .as_ref()
                .and_then(|usage| usage.provider_prompt_usage)
                .expect("the local Child retained provider-reported prompt usage");
            assert_eq!(prompt_usage.input_tokens, 41);
            assert_eq!(prompt_usage.cache_read_input_tokens, 0);
            let child_dir = data
                .join("sessions")
                .join(&cold.root_session_id)
                .join("children")
                .join(&id);
            let call_ids: Vec<_> = std::fs::read_dir(child_dir)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .filter_map(|name| {
                    let call_id = name
                        .to_str()?
                        .strip_prefix("child-model-call-usage-")?
                        .strip_suffix(".json")?;
                    Some(uuid::Uuid::parse_str(call_id).unwrap())
                })
                .collect();
            assert_eq!(call_ids.len(), 1, "one durable receipt per provider call");
            let receipt = cold_store
                .load_child_model_call_usage(&cold.root_session_id, &id, call_ids[0])
                .await
                .unwrap()
                .expect("the Child call receipt survives Host shutdown");
            assert_eq!(receipt.schema_version, 1);
            assert_eq!(receipt.root_session_id, cold_root.id);
            assert_eq!(receipt.child_session_id, cold.id);
            assert_eq!(receipt.session_created_at, cold.created_at);
            assert_eq!(receipt.run_id, activation.run_id);
            assert_eq!(receipt.activation_attempt, cold_actor.actor.current_attempt);
            assert_eq!(receipt.call.call_id, call_ids[0]);
            assert_eq!(receipt.call.model_id.as_deref(), Some("plain-child"));
            assert_eq!(receipt.call.status, bamboo_domain::ModelCallStatus::Success);
            assert_eq!(
                receipt.call.usage,
                bamboo_domain::ProviderUsageEvidence::Confirmed {
                    counts: bamboo_domain::ModelTokenUsage {
                        input_tokens: Some(41),
                        output_tokens: Some(7),
                        cache_read_input_tokens: Some(0),
                        ..Default::default()
                    },
                    total_tokens: Some(48),
                }
            );
        }
    }
    if let Some(browser) = &mut browser {
        let archive = browser.host_log.take();
        let (mut restarted, log_start) =
            start_with_static_dir(&data, port, Some(&browser.static_dir));
        restarted.record_cleanup(
            "restarted_host",
            Some(browser.info.with_extension("cleanup.jsonl")),
        );
        let restarted_host_pid = restarted.0.id();
        actor_readiness::ready(
            &mut restarted.0,
            &client,
            Some(([127, 0, 0, 1], port).into()),
            &data,
            log_start,
            &format!("scenario=message_only execution={execution:?} browser=true stage=recovery"),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        browser.host_log = archive;
        drop(restart_admission);
        browser.phase(
            "restarted",
            json!({"restarted":true,"host_pid":restarted_host_pid,
            "previous_host_pid":initial_host_pid,"previous_host_killed_and_waited":true}),
        );
        assert_eq!(browser.wait("done", &mut restarted).await["pass"], true);
        let (killed, waited) = restarted.kill_and_wait("completed_transport_cleanup");
        killed.unwrap();
        waited.unwrap();
        drop(restarted);
        assert_eq!(
            probe.child_calls.load(Ordering::SeqCst),
            1,
            "restart did not admit another Child execution"
        );
        let after = SessionStoreV2::for_test(data.clone()).await;
        let child = after.expect_session(&id).await;
        assert_eq!(
            serde_json::to_value(&child.messages).unwrap(),
            serde_json::to_value(&completed.messages).unwrap()
        );
        let parent = after.expect_session("plain-root").await;
        assert_eq!(
            serde_json::to_value(&parent.messages).unwrap(),
            serde_json::to_value(&parent_completed.messages).unwrap()
        );
        assert_message_only_child_outcome(&parent, &child, &activation.run_id);
        assert_eq!(probe.outcome_calls.load(Ordering::SeqCst), 1);
        assert_eq!(probe.progress_calls.load(Ordering::SeqCst), progress_calls);
        assert_eq!(probe.root_calls.load(Ordering::SeqCst), 2 + progress_calls);
        let actor = after.inspect_actor(&id).await.unwrap();
        assert_eq!(actor.actor.current_attempt, 1);
        assert_eq!(actor.activation.as_ref().unwrap().run_id, activation.run_id);
        assert_eq!(
            actor.activation.as_ref().unwrap().status,
            ActorActivationStatus::Succeeded
        );
        if execution == MessageOnlyExecution::Tokio {
            assert!(actor.activation.as_ref().unwrap().placement_ref.is_none());
            assert_no_message_only_broker_artifacts(&data);
            assert_eq!(
                assert_message_only_tokio_observation(&child, &activation.run_id, "stopped"),
                assert_message_only_tokio_observation(&completed, &activation.run_id, "stopped")
            );
            assert_message_only_completion_source(&child, &activation.run_id);
            assert_eq!(
                child.metadata["runtime.child_completion_source_v1"],
                completed.metadata["runtime.child_completion_source_v1"]
            );
        }
        browser.phase(
            "native",
            json!({"pass":true,"execution_kind":execution.as_str(),"held_cut_runs":runs.len(),
            "root_provider_calls":probe.root_calls.load(Ordering::SeqCst),
            "root_progress_calls":probe.progress_calls.load(Ordering::SeqCst),
            "root_outcome_calls":probe.outcome_calls.load(Ordering::SeqCst),
            "child_provider_calls":probe.child_calls.load(Ordering::SeqCst),
            "actor_id":id,"activation_id":activation.activation_id,"attempt":1,
            "initial_host_pid":initial_host_pid,"restarted_host_pid":restarted_host_pid,
            "host_killed_and_waited":true}),
        );
    }
    eprintln!(
        "message-only native evidence: {}",
        json!({"execution_kind":execution.as_str(),"call_id":MESSAGE_ONLY_CALL,"caller_keys":["message"],"actor_id":id,"root_provider_calls":probe.root_calls.load(Ordering::SeqCst),"child_provider_calls":probe.child_calls.load(Ordering::SeqCst),"actual_runs":runs.len(),"default_role":"worker","cold_answer":cold.messages.last().unwrap().content,"host_killed_and_waited":true})
    );
    handle.stop(false).await;
}

#[actix_web::test]
async fn actual_message_only_subagent_creates_and_completes_one_local_child() {
    Box::pin(message_only_fixture(
        None,
        MessageOnlyExecution::LegacyWorker,
    ))
    .await;
}

#[actix_web::test]
async fn actual_message_only_tokio_subagent_creates_and_completes_one_local_child() {
    Box::pin(message_only_fixture(None, MessageOnlyExecution::Tokio)).await;
}

/// Historical name: this fixture explicitly selects the legacy Worker.
/// Build separately with --no-run, then start this exact ignored fixture while
/// Lotus runs playwright.actor-runtime.config.ts. No real provider is contacted.
#[actix_web::test]
#[ignore = "requires built Lotus and its focused real Actor browser test"]
async fn actual_message_only_native_actor_browser_fixture() {
    Box::pin(message_only_fixture(
        Some(ActorBrowserFixture::from_env()),
        MessageOnlyExecution::LegacyWorker,
    ))
    .await;
}

/// Native Tokio acceptance uses the actual CLI Host with no legacy Worker config.
/// Lotus must explicitly select v2 snapshots and execution_kind=tokio.
#[actix_web::test]
#[ignore = "requires built Lotus and its focused real Tokio Actor browser test"]
async fn actual_message_only_tokio_actor_browser_fixture() {
    Box::pin(message_only_fixture(
        Some(ActorBrowserFixture::from_env()),
        MessageOnlyExecution::Tokio,
    ))
    .await;
}

include!("../support/completed_cold_batch_native.rs");
