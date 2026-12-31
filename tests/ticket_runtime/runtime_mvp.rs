//! Real local Host/native Worker processes with a controlled HTTP provider.
//! This is Runtime acceptance; it makes no real-model semantic-quality claim.
use crate::fixture::{
    command, dispatch_response_with_settings_retry, dispatch_with_settings_retry, get, post,
    Fixture, Probe,
};
use bamboo_engine::ticket_worker_plan::tickets::content_hash;
use serde_json::{json, Value};
use std::{sync::atomic::Ordering, time::Duration};

#[test]
fn scripted_worker_requires_exact_native_tools_and_local_discovery() {
    let probe = Probe::default();
    let matches = |names: &[&str]| {
        let tools = names
            .iter()
            .map(|name| json!({"type":"function","function":{"name":name}}))
            .collect::<Vec<_>>();
        probe.worker_tools(&json!({"tools":tools}), &["Task", "Read"])
    };
    let discover = "discover_capabilities";
    assert!(matches(&[discover, "Read", "Task"]));
    assert!(!matches(&["Task", "Read"]));
    assert!(!matches(&["Task", "Task", discover]));
    assert!(!matches(&["Task", "Read", "session_message"]));
    assert!(!matches(&["Task", "Read", discover, "Write"]));
}

#[actix_web::test]
async fn ticket_restart_discovers_a_new_listener_while_the_old_port_is_occupied() {
    let started = tokio::time::Instant::now();
    let mut f = Fixture::new().await;
    eprintln!(
        "Ticket initial setup ready_ms={}",
        started.elapsed().as_millis()
    );
    let previous = f.base.clone();
    let address = previous
        .strip_prefix("http://")
        .unwrap()
        .strip_suffix("/api/v1")
        .unwrap();
    drop(f.host.take());

    // Model a broker owning the old HTTP address throughout the next launch.
    let occupied = std::net::TcpListener::bind(address).unwrap();
    occupied.set_nonblocking(true).unwrap();
    let restarted = tokio::time::Instant::now();
    f.restart().await;
    assert_ne!(f.base, previous);
    let pid = f.host.as_ref().unwrap().0.id();
    eprintln!(
        "Ticket restart host_pid={pid} ready_ms={}",
        restarted.elapsed().as_millis()
    );
    let requested = tokio::time::Instant::now();
    restart_scope(&f.client, &f.base, pid)
        .await
        .unwrap_or_else(|diagnostic| panic!("{diagnostic}"));
    eprintln!(
        "Ticket restart scope available elapsed_ms={}",
        requested.elapsed().as_millis()
    );
    assert_eq!(
        occupied.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    f.finish().await;
}

async fn restart_scope(client: &reqwest::Client, base: &str, pid: u32) -> Result<Value, String> {
    crate::fixture::command_scope(client, base, "after_restart", "restart_probe", pid).await
}

#[actix_web::test]
async fn restart_scope_rejects_empty_408_without_retry_after_complete_health() {
    use crate::fixture::{fixture_http_client, host_healthy};
    use wiremock::{
        matchers::{method, path},
        Mock, MockServer, ResponseTemplate,
    };

    let server = MockServer::start().await;
    let client = fixture_http_client();
    let base = format!("{}/api/v1", server.uri());
    for (body, healthy) in [("O", false), ("OK", true)] {
        let probe = Mock::given(method("GET"))
            .and(path("/api/v1/health"))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        assert_eq!(host_healthy(&client, &base).await, healthy);
        drop(probe);
    }
    Mock::given(method("GET"))
        .and(path("/api/v1/tickets/scope"))
        .respond_with(ResponseTemplate::new(408))
        .expect(1)
        .mount(&server)
        .await;
    let failure = tokio::time::timeout(Duration::from_secs(15), restart_scope(&client, &base, 123))
        .await
        .expect("bounded restart probe")
        .unwrap_err();
    assert!(failure.starts_with(
        "GET /tickets/scope operation=restart_probe boundary=after_restart host_pid=123 phase=headers status=408 reason=http elapsed_ms="
    ));
}

#[actix_web::test]
async fn dispatch_retries_the_identical_command_after_a_settings_lock() {
    use actix_web::{web, App, HttpResponse, HttpServer};
    use std::sync::Mutex;

    let observed = web::Data::new(Mutex::new(Vec::<Value>::new()));
    let requests = observed.clone();
    let server = HttpServer::new(move || {
        App::new().app_data(requests.clone()).route(
            "/tickets/dispatch",
            web::post().to(
                |requests: web::Data<Mutex<Vec<Value>>>, body: web::Json<Value>| async move {
                    let mut requests = requests.lock().unwrap();
                    requests.push(body.into_inner());
                    match requests.len() {
                        1 | 3 => HttpResponse::Locked().json(json!({"error":{
                            "message":"resource_blocked: Retry the dispatch after Work settings finish updating.",
                            "type":"api_error"
                        }})),
                        2 => HttpResponse::Ok().json(json!({"status":"accepted_for_dispatch"})),
                        _ => HttpResponse::Locked().json(json!({"error":{
                            "message":"resource_blocked: workspace has an unconfirmed or active owner",
                            "type":"api_error"
                        }})),
                    }
                },
            ),
        )
    })
    .workers(1)
    .bind(("127.0.0.1", 0))
    .unwrap();
    let base = format!("http://{}", server.addrs()[0]);
    let server = server.run();
    let handle = server.handle();
    actix_web::rt::spawn(server);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    let request = json!({"operation_id":"retry-start","expected_seq":19,"expected_epoch":1,
        "operations":[{"op":"start","work_id":"work","temp_id":"assignment","workspace":null}]});

    let response = dispatch_with_settings_retry(&client, &base, &request).await;
    assert_eq!(response["status"], "accepted_for_dispatch");

    let mut blocked = request.clone();
    blocked["operation_id"] = json!("retry-blocked");
    let (status, body) = dispatch_response_with_settings_retry(&client, &base, &blocked).await;
    assert_eq!(status, reqwest::StatusCode::LOCKED);
    let response: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        response["error"]["message"],
        "resource_blocked: workspace has an unconfirmed or active owner"
    );
    assert_eq!(
        *observed.lock().unwrap(),
        vec![request.clone(), request, blocked.clone(), blocked]
    );
    handle.stop(false).await;
}

#[actix_web::test]
async fn actual_ticket_native_worker_create_plan_submit_accept_restart() {
    let mut f = Fixture::new().await;
    let client = f.client.clone();
    let base = f.base.clone();
    let data = f.data.clone();
    let calls = f.probe.clone();
    let create = command(&client, &base, "create-one", json!([
        {"op":"create","temp_id":"work","kind":"work","parent":null,"depends_on":[],
            "contract":{"title":"TICKET_E2E_1481","objective":"Return TICKET_E2E_1481_DONE and update only your private plan.","constraints":["Never alter the Supervisor plan"],"acceptance":["Exact output bytes"],"user_acceptance_required":true,"allowed_tools":["Task"]}},
        {"op":"ready","work_id":"work"}])).await;
    let created = post(&client, &base, "/tickets/update", &create).await;
    let work = created["ids"]["work"].as_str().unwrap();
    let start_request = command(
        &client,
        &base,
        "start-one",
        json!([{"op":"start","work_id":work,"temp_id":"assignment","workspace":null}]),
    )
    .await;
    let started = post(&client, &base, "/tickets/dispatch", &start_request).await;
    eprintln!("Ticket dispatch observation: {}", started["runtime"]);
    assert_eq!(started["status"], "accepted_for_dispatch");
    assert_eq!(started["errors"], json!([]), "{started}");
    let key = started["runtime"][0]["dispatch_key"].as_str().unwrap();
    let inspect = json!({"ids":[work],"depth":0,"budget_bytes":65536,"fixed_commit":null});
    let view = tokio::time::timeout(Duration::from_secs(90), async {
        let mut last_seq = Value::Null;
        loop {
            let view = post(&client, &base, "/tickets/inspect", &inspect).await;
            if last_seq != view["snapshot"]["seq"] {
                eprintln!(
                    "Ticket seq {}; Work {}; Assignment {}; plan revision {}; provider calls {}",
                    view["snapshot"]["seq"],
                    view["data"][0]["ticket"]["state"],
                    view["data"][0]["assignments"][0]["state"],
                    view["data"][0]["assignments"][0]["plan"]["plan_revision"],
                    calls.calls.load(Ordering::SeqCst)
                );
                last_seq = view["snapshot"]["seq"].clone();
            }
            if view["data"][0]["ticket"]["state"] == "submitted" {
                break view;
            }
            assert_ne!(
                view["data"][0]["assignments"][0]["state"],
                "failed",
                "native Worker failed before submission: {}",
                std::fs::read_to_string(data.join("host.log")).unwrap()
            );
            assert!(
                f.host.as_mut().unwrap().0.try_wait().unwrap().is_none(),
                "Host exited during Worker run"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "actual Ticket Worker completion: {}",
            std::fs::read_to_string(data.join("host.log")).unwrap()
        )
    });
    assert_eq!(
        calls.calls.load(Ordering::SeqCst),
        2,
        "actual native Task callback then final output"
    );
    assert_eq!(
        view["data"][0]["assignments"][0]["plan"]["steps"][0]["id"],
        "own-step"
    );
    assert_eq!(
        view["data"][0]["assignments"][0]["process_stopped"], true,
        "owned native process was reaped before resource release"
    );
    let submission = view["data"][0]["ticket"]["current_submission"]
        .as_str()
        .unwrap();
    let hash = view["data"][0]["submissions"][0]["artifacts"][0]["sha256"]
        .as_str()
        .unwrap();
    let output = client
        .get(format!("{base}/tickets/artifacts/{hash}"))
        .send()
        .await
        .unwrap();
    assert!(output.status().is_success());
    assert_eq!(output.text().await.unwrap(), "TICKET_E2E_1481_DONE");
    let child = get(&client, &base, &format!("/tickets/dispatch/{key}")).await;
    assert_eq!(child["status"], "terminal");
    let run = child["receipt"]["run_id"].clone();
    let accept = command(&client, &base, "accept-one", json!([{"op":"accept","work_id":work,"submission_id":submission,"evidence":["Verified exact Artifact output"]}])).await;
    post(&client, &base, "/tickets/update", &accept).await;
    assert_eq!(
        post(&client, &base, "/tickets/inspect", &inspect).await["data"][0]["ticket"]["state"],
        "accepted"
    );
    f.restart().await;
    let replay = post(&client, &f.base, "/tickets/dispatch", &start_request).await;
    assert_eq!(replay["receipt"], started["receipt"]);
    assert_eq!(
        replay["runtime"][0]["observation"]["receipt"]["run_id"],
        run
    );
    assert_eq!(
        calls.calls.load(Ordering::SeqCst),
        2,
        "restart does not reexecute a terminal dispatch"
    );
    assert_eq!(
        post(&client, &f.base, "/tickets/inspect", &inspect).await["data"][0]["ticket"]["state"],
        "accepted"
    );
    f.finish().await;
}

const VERIFIED_RESULT: &str = "verified local result";
const REWORK_CONTEXT: &str = "The host returned previous submission";

fn artifact_verification_worker(body: &Value, probe: &Probe) -> Option<(Value, &'static str)> {
    if !probe.worker_tools(body, &["Task"]) {
        return None;
    }
    let input = body["messages"].to_string();
    assert!(input.contains(&content_hash(VERIFIED_RESULT.as_bytes())));
    let rework = input.contains(REWORK_CONTEXT);
    let attempt = probe.calls.fetch_add(1, Ordering::SeqCst);
    assert_eq!(
        rework,
        attempt == 1,
        "rework must receive the original Work's verification result"
    );
    let output = if rework {
        VERIFIED_RESULT
    } else {
        "wrong local result"
    };
    Some((json!({"content": output}), "stop"))
}

#[actix_web::test]
async fn actual_native_work_verifies_its_artifact_and_returns_for_rework_before_acceptance() {
    let mut fixture = Fixture::new().await;
    *fixture.probe.controlled_response.lock().unwrap() = Some(artifact_verification_worker);
    let client = fixture.client.clone();
    let base = fixture.base.clone();
    let expected = content_hash(VERIFIED_RESULT.as_bytes());
    let create = command(&client, &base, "create-verified", json!([
        {"op":"create","temp_id":"work","kind":"work","parent":null,"depends_on":[],
         "contract":{"title":"Verify local artifact","objective":"Return the exact text verified local result",
                     "constraints":[],"acceptance":["Exact output bytes"],
                     "user_acceptance_required":true,"allowed_tools":["Task"]}},
        {"op":"set_artifact_verification","work_id":"work","expected_sha256":expected},
        {"op":"ready","work_id":"work"}
    ])).await;
    let created = post(&client, &base, "/tickets/update", &create).await;
    let work = created["ids"]["work"].as_str().unwrap();
    let inspect = json!({"ids":[work],"depth":0,"budget_bytes":65536});
    let mut accepted_candidate = None;

    for (generation, state, verdict) in [(1, "ready", "failed"), (2, "submitted", "passed")] {
        let dispatch = command(
            &client,
            &base,
            &format!("verified-start-{generation}"),
            json!([{"op":"start","work_id":work,"temp_id":"assignment","workspace":null}]),
        )
        .await;
        let started = dispatch_with_settings_retry(&client, &base, &dispatch).await;
        assert_eq!(started["status"], "accepted_for_dispatch", "{started}");
        assert_eq!(started["errors"], json!([]), "{started}");
        let proof = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let view = post(&client, &base, "/tickets/inspect", &inspect).await;
                let row = &view["data"][0];
                if row["ticket"]["state"] == state && row["ticket"]["generation"] == generation {
                    return row.clone();
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the real Host publishes the verified Work transition");
        let submission = proof["submissions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["generation"] == generation)
            .expect("historical or current submission retained");
        assert_eq!(
            submission["artifact_verification"],
            json!({
                "expected_sha256": expected, "status": verdict
            })
        );
        assert_eq!(proof["ticket"]["accepted_submission"], Value::Null);
        let assignments = proof["assignments"].as_array().unwrap();
        assert_eq!(
            assignments
                .iter()
                .filter(|attempt| attempt["generation"] == generation)
                .count(),
            1,
            "one Assignment for dispatch generation {generation}"
        );
        let assignment = assignments
            .iter()
            .find(|attempt| attempt["id"] == submission["assignment_id"])
            .expect("submission's exact Assignment");
        assert_eq!(assignment["process_stopped"], true);
        if state == "submitted" {
            let hash = submission["artifacts"][0]["sha256"].as_str().unwrap();
            let artifact = client
                .get(format!("{base}/tickets/artifacts/{hash}"))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            assert_eq!(artifact.text().await.unwrap(), VERIFIED_RESULT);
            accepted_candidate = Some(submission["id"].clone());
        }
    }
    fixture.restart().await;
    let restored = post(&client, &fixture.base, "/tickets/inspect", &inspect).await;
    let row = &restored["data"][0];
    let submission = accepted_candidate.expect("verified current Submission");
    assert_eq!(row["ticket"]["current_submission"], submission);
    assert_eq!(row["ticket"]["state"], "submitted");
    assert_eq!(fixture.probe.calls.load(Ordering::SeqCst), 2);
    let accept = command(&client, &fixture.base, "accept-verified", json!([
        {"op":"accept","work_id":work,"submission_id":submission,"evidence":["Owner reviewed the verified output"]}
    ])).await;
    post(&client, &fixture.base, "/tickets/update", &accept).await;
    let accepted = post(&client, &fixture.base, "/tickets/inspect", &inspect).await;
    assert_eq!(
        accepted["data"][0]["ticket"]["accepted_submission"],
        submission
    );
    fixture.finish().await;
}
