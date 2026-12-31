//! Standalone stop client against a recorder and the real run-selection route.
use super::*;

const EXACT: &str = "/api/v1/sessions/fixture/runs/stop";
const SESSION: &str = "/api/v1/stop/fixture";

async fn stop(root: &Path, server: &str, args: &[&str]) -> Output {
    run_to_exit(
        bamboo(root)
            .args(["stop", "fixture", "--server-url", server])
            .args(args),
    )
    .await
}

#[tokio::test]
async fn session_stop_remains_explicit_in_help_and_uses_the_legacy_route() {
    let dir = tempfile::tempdir().unwrap();
    let help = run(bamboo(dir.path()).args(["stop", "--help"])).await;
    let help = String::from_utf8(help.stdout).unwrap();
    assert!(
        help.contains("--run-id") && help.contains("session-wide"),
        "{help}"
    );
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(SESSION))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"message":"Agent execution stopped"})),
        )
        .mount(&server)
        .await;
    let output = stop(dir.path(), &server.uri(), &[]).await;
    assert!(output.status.success());
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert!(!requests[0].headers.contains_key("Bamboo-Run-Id"));
}

#[tokio::test]
async fn invalid_run_selectors_do_not_send_a_request() {
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    for args in [
        vec!["--run-id"],
        vec!["--run-id", ""],
        vec!["--run-id", "a b"],
        vec!["--run-id", "é"],
        vec!["--run-id", "run-A", "--run-id", "run-B"],
        vec!["--run-id", &"a".repeat(129)],
    ] {
        assert!(
            !stop(dir.path(), &server.uri(), &args)
                .await
                .status
                .success(),
            "{args:?}"
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn exact_stop_requires_matching_receipts_and_never_falls_back() {
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let ack = json!({"success":true,"session_id":"fixture","run_id":"run-A"});
    let mut pending = ack.clone();
    pending["status"] = json!("cancellation_requested");
    let mut cases = vec![
        (ResponseTemplate::new(200).set_body_json(&ack), true),
        (ResponseTemplate::new(202).set_body_json(pending), true),
        (
            ResponseTemplate::new(200).set_body_string("not JSON"),
            false,
        ),
        (
            ResponseTemplate::new(200).set_body_json(json!({"success":true})),
            false,
        ),
        (ResponseTemplate::new(400), false),
        (ResponseTemplate::new(404), false),
        (ResponseTemplate::new(409).set_body_json(&ack), false),
        (
            ResponseTemplate::new(307).insert_header("Location", SESSION),
            false,
        ),
    ];
    for (key, value) in [
        ("run_id", json!("run-B")),
        ("session_id", json!("other")),
        ("run_id", json!(1)),
        ("success", json!(false)),
    ] {
        let mut wrong = ack.clone();
        wrong[key] = value;
        cases.push((ResponseTemplate::new(200).set_body_json(wrong), false));
    }
    for (response, success) in cases {
        server.reset().await;
        Mock::given(method("POST"))
            .and(path(EXACT))
            .respond_with(response)
            .mount(&server)
            .await;
        let out = stop(dir.path(), &server.uri(), &["--run-id", "run-A"]).await;
        assert_eq!(out.status.success(), success, "{out:?}");
        if success {
            let text = String::from_utf8(out.stdout).unwrap();
            assert!(
                text.contains("cancellation requested") && text.contains("run-A"),
                "{text}"
            );
            assert!(!text.contains("stopped"));
        } else {
            assert!(out.stdout.is_empty());
        }
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].url.path(), EXACT);
        let ids: Vec<_> = requests[0]
            .headers
            .get_all("Bamboo-Run-Id")
            .iter()
            .collect();
        assert_eq!(ids, ["run-A"]);
    }
}

#[actix_web::test]
async fn delayed_stop_for_a_leaves_b_running_even_when_the_selector_is_lost() {
    use actix_web::{web, App, HttpServer};
    use bamboo_agent::server::{
        agent_routes,
        app_state::{AgentRunner, AgentStatus, AppState},
    };

    let dir = tempfile::tempdir().unwrap();
    let (state, _discovery) = AppState::new_for_headless(dir.path().to_owned())
        .await
        .unwrap();
    let state = web::Data::new(state);
    let host = state.clone();
    let server = HttpServer::new(move || App::new().app_data(host.clone()).configure(agent_routes))
        .workers(1)
        .bind(("127.0.0.1", 0))
        .unwrap();
    let base = format!("http://{}", server.addrs()[0]);
    let server = server.run();
    let handle = server.handle();
    let task = actix_web::rt::spawn(server);

    let mut a = AgentRunner::new();
    a.status = AgentStatus::Running;
    let first = a.run_id.clone();
    let mut b = AgentRunner::new();
    b.status = AgentStatus::Running;
    let second = b.run_id.clone();
    let cancel = b.cancel_token.clone();
    {
        let mut runners = state.agent_runners.write().await;
        runners.insert("fixture".into(), a);
        runners.insert("fixture".into(), b);
    }
    let stale = stop(dir.path(), &base, &["--run-id", &first]).await;
    assert!(!stale.status.success());
    assert!(
        String::from_utf8_lossy(&stale.stderr).contains("409"),
        "{stale:?}"
    );
    let stripped = reqwest::Client::new()
        .post(format!("{base}{EXACT}"))
        .send()
        .await
        .unwrap();
    assert_eq!(stripped.status(), 400);
    assert!(!cancel.is_cancelled());
    {
        let runners = state.agent_runners.read().await;
        assert_eq!(runners["fixture"].run_id, second);
        assert!(matches!(runners["fixture"].status, AgentStatus::Running));
    }
    let current = stop(dir.path(), &base, &["--run-id", &second]).await;
    assert!(current.status.success(), "{current:?}");
    assert!(cancel.is_cancelled());
    handle.stop(false).await;
    task.await.unwrap().unwrap();
    state.shutdown().await;
}
