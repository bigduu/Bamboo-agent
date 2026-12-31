use super::*;

const CREATED: &str = "2026-12-30T18:18:57.123456789+08:00";
const ENDPOINT: &str = "/api/v1/sessions/fixture/runs/run-A/output";

fn snapshot() -> Value {
    json!({
        "session_id": "fixture", "run_id": "run-A",
        "session_created_at": "2026-12-30T10:18:57.123456789Z",
        "input": {"message_id": "first-input", "ingress_seq": 1},
        "output_scope": "visible_messages", "runner_status": "completed",
        "output_truncated": false,
        "output": {
            "version": 3, "terminal": "complete", "history_committed": true,
            "messages": [{"id": "earlier", "content": "answer A", "created_at": "2026-12-30T10:19:00Z"}]
        }
    })
}

async fn fetch(server: &MockServer, response: ResponseTemplate) -> Output {
    server.reset().await;
    Mock::given(method("GET"))
        .and(path(ENDPOINT))
        .and(header("Bamboo-Session-Created-At", CREATED))
        .respond_with(response)
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v1/history/fixture"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "messages": [{"id": "earlier", "content": "answer A"}, {"id": "later", "content": "answer B"}],
            "truncated": true, "total_message_count": 4
        })))
        .expect(0)
        .mount(server)
        .await;
    let home = tempfile::tempdir().unwrap();
    let result = bamboo(home.path())
        .args([
            "session",
            "output",
            "fixture",
            "--session-created-at",
            CREATED,
            "--run-id",
            "run-A",
            "--server-url",
            &server.uri(),
        ])
        .output()
        .await
        .unwrap();
    server.verify().await;
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    result
}

#[tokio::test]
async fn selects_the_original_run_and_preserves_visible_output_metadata() {
    let server = MockServer::start().await;
    let mut value = snapshot();
    for live in [false, true] {
        if live {
            value["runner_status"] = json!("running");
            value["output"]["terminal"] = Value::Null;
            value["output"]["history_committed"] = json!(false);
            value["output_truncated"] = json!(true);
        }
        let result = fetch(&server, ResponseTemplate::new(200).set_body_json(&value)).await;
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&result.stdout).unwrap(),
            value
        );
    }
}

#[tokio::test]
async fn rejects_a_different_session_birth_run_or_scope_before_printing() {
    let server = MockServer::start().await;
    for (field, wrong) in [
        ("session_id", json!("other")),
        (
            "session_created_at",
            json!("2026-12-30T10:18:57.123456788Z"),
        ),
        ("run_id", json!("run-B")),
        ("output_scope", json!("history")),
        ("output", json!({"messages": "answer B"})),
    ] {
        let mut value = snapshot();
        value[field] = wrong;
        let result = fetch(&server, ResponseTemplate::new(200).set_body_json(value)).await;
        assert!(!result.status.success(), "{field}");
        assert!(result.stdout.is_empty(), "{field}");
        assert!(!result.stderr.is_empty(), "{field}");
    }
}

#[tokio::test]
async fn unavailable_selection_never_falls_back_or_starts_another_turn() {
    let server = MockServer::start().await;
    let redirected = fetch(
        &server,
        ResponseTemplate::new(302).insert_header("Location", "/api/v1/history/fixture"),
    )
    .await;
    assert!(!redirected.status.success());
    assert!(redirected.stdout.is_empty());
    for status in [403, 404, 409, 410, 503] {
        let result = fetch(
            &server,
            ResponseTemplate::new(status).set_body_string("unavailable"),
        )
        .await;
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains(&format!("HTTP {status}")), "{error}");
    }
}

#[tokio::test]
async fn requires_both_selectors_and_a_valid_timestamp_before_requesting_output() {
    let server = MockServer::start().await;
    let home = tempfile::tempdir().unwrap();
    for args in [
        &["--session-created-at", CREATED][..],
        &["--run-id", "run-A"],
        &["--run-id", "run-A", "--session-created-at", "yesterday"],
    ] {
        let result = bamboo(home.path())
            .args([
                "session",
                "output",
                "fixture",
                "--server-url",
                &server.uri(),
            ])
            .args(args)
            .output()
            .await
            .unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}
