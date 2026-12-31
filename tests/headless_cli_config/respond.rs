//! Exercise the installed respond command against an isolated server.
use super::*;

const PENDING: &str = "/api/v1/respond/fixture/pending";
const DECISIONS: &str = "/api/v1/sessions/fixture/permission-decisions";

fn request() -> Value {
    json!({
        "has_pending_question":true,"tool_call_id":"write-1","interaction_kind":"permission",
        "question":"Allow fixture write?", "options":["Approve","Deny"],
        "permission_request":{
            "session_id":"fixture","request_id":"write-1","request_generation":"generation-1",
            "allowed_decisions":["allow_once","deny_once"]
        }
    })
}

async fn serve(pending: Value) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(PENDING))
        .respond_with(ResponseTemplate::new(200).set_body_json(pending))
        .mount(&server)
        .await;
    server
}

async fn respond(root: &Path, server: &MockServer, args: &[&str]) -> Output {
    run_to_exit(
        bamboo(root)
            .args(["respond", "fixture", "--server-url", &server.uri()])
            .args(args),
    )
    .await
}

#[tokio::test]
async fn installed_client_binds_one_decision_to_the_reviewed_request() {
    let dir = tempfile::tempdir().unwrap();
    let server = serve(request()).await;
    Mock::given(method("POST"))
        .and(path("/api/v1/respond/fixture"))
        .respond_with(ResponseTemplate::new(409))
        .mount(&server)
        .await;
    let shown = respond(dir.path(), &server, &["--pending"]).await;
    assert!(shown.status.success());
    let display = String::from_utf8(shown.stdout).unwrap();
    assert!(
        display.contains("--request-generation generation-1"),
        "{display}"
    );
    for (answer, choice) in [("Approve", "allow_once"), ("Deny", "deny_once")] {
        let expected = json!({
            "request_id":"write-1","request_generation":"generation-1",
            "decision":choice,"confirm_global":false
        });
        Mock::given(method("POST")).and(path(DECISIONS))
            .and(wiremock::matchers::body_json(&expected))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "success":true,"receipt":{"session_id":"fixture","decision":expected},"auto_resume_status":"started"
            }))).expect(1).mount(&server).await;
        let output = respond(
            dir.path(),
            &server,
            &[answer, "--request-generation", "generation-1"],
        )
        .await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert!(!server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .any(|r| r.url.path() == "/api/v1/respond/fixture"));
}

#[tokio::test]
async fn stale_or_unavailable_approval_never_submits_text() {
    let dir = tempfile::tempdir().unwrap();
    let mut unavailable = request();
    unavailable["permission_request"] = Value::Null;
    let mut replaced = request();
    replaced["permission_request"]["request_generation"] = json!("replacement");
    let mut limited = request();
    limited["permission_request"]["allowed_decisions"] = json!(["deny_once"]);
    let mut foreign = request();
    foreign["permission_request"]["session_id"] = json!("another-session");
    let mut mismatched = request();
    mismatched["tool_call_id"] = json!("different");
    for pending in [unavailable, replaced, limited, foreign, mismatched] {
        let server = serve(pending).await;
        let output = respond(
            dir.path(),
            &server,
            &["Approve", "--request-generation", "generation-1"],
        )
        .await;
        assert!(!output.status.success());
        let seen = server.received_requests().await.unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].url.path(), PENDING);
    }
}

#[tokio::test]
async fn unavailable_authority_or_a_race_never_falls_back_to_plain_text() {
    let dir = tempfile::tempdir().unwrap();
    for code in [403, 409, 200] {
        let server = serve(request()).await;
        let unbound = respond(dir.path(), &server, &["Approve"]).await;
        assert!(!unbound.status.success());
        assert!(String::from_utf8_lossy(&unbound.stderr).contains("--request-generation"));
        Mock::given(method("POST")).and(path(DECISIONS))
            .respond_with(ResponseTemplate::new(code).set_body_json(json!({
                "success":true,
                "receipt":{"session_id":"different","decision":{"request_generation":"replacement"}},
                "message":"private diagnostic"
            }))).expect(1).mount(&server).await;
        let output = respond(
            dir.path(),
            &server,
            &["Approve", "--request-generation", "generation-1"],
        )
        .await;
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!error.contains("private diagnostic"));
        if code != 200 {
            assert!(error.contains(&code.to_string()), "{error}");
        }
        assert_eq!(
            server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .filter(|r| r.method.as_str() == "POST")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn ordinary_answers_remain_bound_to_the_pending_question() {
    let dir = tempfile::tempdir().unwrap();
    let server = serve(json!({
        "has_pending_question":true,"interaction_kind":"clarification",
        "tool_call_id":"ask-1","permission_request":null
    }))
    .await;
    Mock::given(method("POST"))
        .and(path("/api/v1/respond/fixture"))
        .and(wiremock::matchers::body_json(
            json!({"response":"Deny","expected_tool_call_id":"ask-1"}),
        ))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"success":true,"auto_resume_status":"started"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let output = respond(dir.path(), &server, &["Deny"]).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
