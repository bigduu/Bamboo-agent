//! Actual Host exits at selected publication boundaries, fresh native Workers.
//! Controlled provider responses are not real-model semantic evaluation.
#![cfg(all(unix, feature = "ticket-runtime-fixtures"))]
#[path = "support/ticket_runtime.rs"]
mod fixture;
use fixture::{get, post, Fixture};
use serde_json::{json, Value};
use std::{sync::atomic::Ordering, time::Duration};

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

async fn command_scope(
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

async fn command(f: &Fixture, boundary: &str, id: &'static str, operations: Value) -> Value {
    let scope = command_scope(
        &f.client,
        &f.base,
        boundary,
        id,
        f.host.as_ref().unwrap().0.id(),
    )
    .await
    .unwrap_or_else(|diagnostic| panic!("{diagnostic}"));
    fixture::command_from_scope(&scope, id, operations)
}

#[actix_web::test]
async fn command_scope_reports_failure_without_retry_or_payload() {
    use wiremock::{
        matchers::{method, path},
        Mock, MockServer, ResponseTemplate,
    };

    for (response, failure) in [
        (None, "phase=send status=none reason=transport"),
        (
            Some((408, "private")),
            "phase=headers status=408 reason=http",
        ),
        (
            Some((200, "private")),
            "phase=body status=200 reason=invalid_json",
        ),
        (
            Some((200, r#"{"available":false,"binding":"private"}"#)),
            "phase=scope status=200 reason=unavailable",
        ),
    ] {
        let server = MockServer::start().await;
        let mock = Mock::given(method("GET")).and(path("/private/tickets/scope"));
        match response {
            None => mock.respond_with_err(|_: &wiremock::Request| {
                std::io::Error::new(std::io::ErrorKind::ConnectionReset, "private")
            }),
            Some((code, body)) => {
                mock.respond_with(ResponseTemplate::new(code).set_body_string(body))
            }
        }
        .expect(1)
        .mount(&server)
        .await;
        let error = command_scope(
            &fixture::fixture_http_client(),
            &format!("{}/private", server.uri()),
            "after_head",
            "start",
            123,
        )
        .await
        .unwrap_err();
        assert!(error.starts_with(&format!(
            "GET /tickets/scope operation=start boundary=after_head host_pid=123 {failure} elapsed_ms="
        )));
        assert!(!error.contains("private"));
        assert!(error.len() < 200);
    }
}

async fn create(f: &Fixture, boundary: &str) -> String {
    let request = command(f, boundary, "create", json!([
        {"op":"create","temp_id":"work","kind":"work","parent":null,"depends_on":[],
            "contract":{"title":"TICKET_E2E_1481","objective":"Return TICKET_E2E_1481_DONE using only your private plan.","constraints":["Own plan only"],"acceptance":["Exact bytes"],"user_acceptance_required":true,"allowed_tools":["Task"]}},
        {"op":"ready","work_id":"work"}])).await;
    post(&f.client, &f.base, "/tickets/update", &request).await["ids"]["work"]
        .as_str()
        .unwrap()
        .into()
}

fn inspect_request(work: &str) -> Value {
    json!({"ids":[work],"depth":0,"budget_bytes":65536,"fixed_commit":null})
}

async fn inspect(f: &Fixture, work: &str) -> Value {
    post(
        &f.client,
        &f.base,
        "/tickets/inspect",
        &inspect_request(work),
    )
    .await
}

async fn wait_for_submission(
    client: &reqwest::Client,
    base: &str,
    work: &str,
    boundary: &str,
    host_pid: u32,
) -> Result<Value, String> {
    let started = tokio::time::Instant::now();
    let mut request_started = started;
    let mut attempt = 0;
    let mut phase = "start";
    let mut status = None;
    let result = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            attempt += 1;
            request_started = tokio::time::Instant::now();
            phase = "send";
            status = None;
            let response = client
                .post(format!("{base}/tickets/inspect"))
                .json(&inspect_request(work))
                .send()
                .await
                .map_err(|error| {
                    if error.is_timeout() {
                        "request timeout"
                    } else {
                        "transport error"
                    }
                })?;
            status = Some(response.status().as_u16());
            if !response.status().is_success() {
                phase = "headers";
                return Err("HTTP error");
            }
            phase = "body";
            let bytes = response.bytes().await.map_err(|_| "body read error")?;
            let view: Value = serde_json::from_slice(&bytes).map_err(|_| "invalid JSON")?;
            if view["data"][0]["ticket"]["state"] == "submitted" {
                return Ok(view);
            }
            phase = "waiting for submission";
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or(Err("recovery deadline"));

    result.map_err(|reason| {
        format!(
            "runtime-submit/{boundary} POST /tickets/inspect {reason}, host_pid={host_pid} \
             attempt={attempt} phase={phase} status={} attempt_ms={} elapsed_ms={}",
            status.map_or_else(|| "none".to_string(), |code| code.to_string()),
            request_started.elapsed().as_millis(),
            started.elapsed().as_millis(),
        )
    })
}

#[actix_web::test]
async fn completion_inspect_reports_408_without_retry_or_payload() {
    use wiremock::{
        matchers::{body_json, method, path},
        Mock, MockServer, ResponseTemplate,
    };

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/tickets/inspect"))
        .and(body_json(inspect_request("private work")))
        .respond_with(ResponseTemplate::new(408).set_body_string("private response"))
        .expect(1)
        .mount(&server)
        .await;
    let diagnostic = wait_for_submission(
        &fixture::fixture_http_client(),
        &server.uri(),
        "private work",
        "after_head",
        123,
    )
    .await
    .unwrap_err();
    assert!(diagnostic.contains("runtime-submit/after_head POST /tickets/inspect HTTP error"));
    assert!(diagnostic.contains("host_pid=123 attempt=1 phase=headers status=408"));
    assert!(!diagnostic.contains("private"));
    assert!(diagnostic.len() < 256);
}

async fn exited(f: &mut Fixture, prefix: &str, boundary: &str) {
    let status = tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            if let Some(status) = f.host.as_mut().unwrap().0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "Host fault did not fire: {}",
            std::fs::read_to_string(f.data.join("host.log")).unwrap()
        )
    });
    assert_eq!(status.code(), Some(71));
    let point = match boundary {
        "before_head" => "BeforeHeadRename",
        "after_head" => "AfterHeadRename",
        _ => panic!("unsupported fixture boundary {boundary}"),
    };
    let expected = format!("TICKET_FIXTURE_EXIT {prefix} {point}");
    assert!(
        f.host.as_ref().unwrap().has_log_record(&expected),
        "missing current-launch record {expected}"
    );
    eprintln!(
        "Verified actual Host exit 71 at {prefix}; Worker calls {}",
        f.probe.calls.load(Ordering::SeqCst)
    );
}

#[actix_web::test]
async fn actual_intent_exit_before_or_after_head_never_launches_unpublished_or_unknown_work() {
    for boundary in ["before_head", "after_head"] {
        let mut f = Fixture::with_fault(Some(("fixture-intent", boundary))).await;
        let work = create(&f, boundary).await;
        let start = command(
            &f,
            boundary,
            "fixture-intent-start",
            json!([{"op":"start","work_id":work,"temp_id":"assignment","workspace":null}]),
        )
        .await;
        assert!(f
            .client
            .post(format!("{}/tickets/dispatch", f.base))
            .json(&start)
            .send()
            .await
            .is_err());
        exited(&mut f, "fixture-intent", boundary).await;
        f.restart().await;
        let view = inspect(&f, &work).await;
        if boundary == "before_head" {
            assert_eq!(view["data"][0]["ticket"]["state"], "ready");
            assert_eq!(view["data"][0]["assignments"], json!([]));
        } else {
            assert_eq!(
                view["data"][0]["assignments"][0]["state"],
                "outcome_unknown"
            );
            let replay = post(&f.client, &f.base, "/tickets/dispatch", &start).await;
            let again = post(&f.client, &f.base, "/tickets/dispatch", &start).await;
            assert_eq!(again["receipt"], replay["receipt"]);
            assert_eq!(
                replay["runtime"][0]["observation"]["status"],
                "outcome_unknown"
            );
            assert_eq!(
                inspect(&f, &work).await["data"][0]["assignments"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
        }
        assert_eq!(f.probe.calls.load(Ordering::SeqCst), 0);
        f.finish().await;
    }
}

#[actix_web::test]
async fn actual_admission_exit_retains_exact_prepared_run_without_worker_execution() {
    for boundary in ["before_head", "after_head"] {
        let mut f = Fixture::with_fault(Some(("runtime-admit/", boundary))).await;
        let work = create(&f, boundary).await;
        let start = command(
            &f,
            boundary,
            "start",
            json!([{"op":"start","work_id":work,"temp_id":"assignment","workspace":null}]),
        )
        .await;
        let dispatched = post(&f.client, &f.base, "/tickets/dispatch", &start).await;
        let key = dispatched["runtime"][0]["dispatch_key"].as_str().unwrap();
        exited(&mut f, "runtime-admit/", boundary).await;
        f.restart().await;
        let observed = get(&f.client, &f.base, &format!("/tickets/dispatch/{key}")).await;
        assert_eq!(observed["status"], "outcome_unknown");
        assert!(observed["receipt"]["run_id"].as_str().is_some());
        let replay = post(&f.client, &f.base, "/tickets/dispatch", &start).await;
        assert_eq!(replay["receipt"], dispatched["receipt"]);
        assert_eq!(replay["runtime"][0]["observation"], observed);
        let view = inspect(&f, &work).await;
        assert_eq!(view["data"][0]["assignments"].as_array().unwrap().len(), 1);
        assert_eq!(
            view["data"][0]["assignments"][0]["state"],
            "outcome_unknown"
        );
        assert_eq!(
            f.probe.calls.load(Ordering::SeqCst),
            0,
            "RunSpec must follow confirmed admission publication"
        );
        f.finish().await;
    }
}

#[actix_web::test]
async fn actual_result_exit_recovers_submission_before_broker_ack_without_reexecution() {
    for boundary in ["before_head", "after_head"] {
        let mut f = Fixture::with_fault(Some(("runtime-submit/", boundary))).await;
        let work = create(&f, boundary).await;
        let start = command(
            &f,
            boundary,
            "start",
            json!([{"op":"start","work_id":work,"temp_id":"assignment","workspace":null}]),
        )
        .await;
        let dispatched = post(&f.client, &f.base, "/tickets/dispatch", &start).await;
        let key = dispatched["runtime"][0]["dispatch_key"].as_str().unwrap();
        exited(&mut f, "runtime-submit/", boundary).await;
        assert_eq!(f.probe.calls.load(Ordering::SeqCst), 2);
        f.restart().await;
        let view = wait_for_submission(
            &f.client,
            &f.base,
            &work,
            boundary,
            f.host.as_ref().unwrap().0.id(),
        )
        .await
        .unwrap_or_else(|diagnostic| panic!("{diagnostic}"));
        assert_eq!(view["data"][0]["assignments"][0]["process_stopped"], true);
        assert_eq!(view["data"][0]["submissions"].as_array().unwrap().len(), 1);
        assert_eq!(view["data"][0]["submissions"][0]["stale"], false);
        let hash = view["data"][0]["submissions"][0]["artifacts"][0]["sha256"]
            .as_str()
            .unwrap();
        let bytes = f
            .client
            .get(format!("{}/tickets/artifacts/{hash}", f.base))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(bytes, "TICKET_E2E_1481_DONE");
        let observed = get(&f.client, &f.base, &format!("/tickets/dispatch/{key}")).await;
        assert_eq!(observed["status"], "terminal");
        let run = observed["receipt"]["run_id"].clone();
        let replay = post(&f.client, &f.base, "/tickets/dispatch", &start).await;
        assert_eq!(replay["receipt"], dispatched["receipt"]);
        assert_eq!(
            replay["runtime"][0]["observation"]["receipt"]["run_id"],
            run
        );
        assert_eq!(f.probe.calls.load(Ordering::SeqCst), 2);
        f.finish().await;
    }
}
