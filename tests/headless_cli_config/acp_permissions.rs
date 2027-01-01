//! Real stdio permission decisions, using the same parked tool as the CLI.
use super::*;

async fn question(client: &mut Client, session: &Value) -> Value {
    let mut call = None;
    let mut pending = false;
    loop {
        let line = client.output.next_line().await.unwrap().expect("ACP frame");
        let frame: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(frame["params"]["sessionId"], *session, "{frame}");
        if frame["method"] == "session/update" {
            let update = &frame["params"]["update"];
            if update["sessionUpdate"] == "tool_call" {
                assert!(call.replace(update["toolCallId"].clone()).is_none());
            } else if update["status"] == "pending" {
                assert_eq!(call.as_ref(), Some(&update["toolCallId"]));
                pending = true;
            }
            continue;
        }
        assert_eq!(frame["method"], "session/request_permission");
        assert!(frame.get("id").is_some() && pending);
        let params = &frame["params"];
        assert_eq!(call.as_ref(), Some(&params["toolCall"]["toolCallId"]));
        assert!(params["toolCall"]["title"]
            .as_str()
            .unwrap()
            .contains(TARGET));
        let display = frame.to_string();
        for secret in [MARKER, "request_generation", "awaiting_permission_approval"] {
            assert!(!display.contains(secret));
        }
        let options = params["options"].as_array().unwrap();
        assert_eq!(options.len(), 2);
        assert_ne!(option(&frame, "allow_once"), option(&frame, "reject_once"));
        return frame;
    }
}

fn option(frame: &Value, kind: &str) -> Value {
    let options = frame["params"]["options"].as_array().unwrap();
    let id = &options.iter().find(|o| o["kind"] == kind).unwrap()["optionId"];
    assert!(id.is_string());
    id.clone()
}

fn selected(frame: &Value, choice: Value) -> Value {
    json!({"id":frame["id"],"result":{"outcome":{"outcome":"selected","optionId":choice}}})
}

async fn expect_withdrawal(client: &mut Client, request: &Value) {
    let line = client
        .output
        .next_line()
        .await
        .unwrap()
        .expect("withdrawal");
    let frame: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(frame["method"], "$/cancel_request", "{frame}");
    assert_eq!(frame["params"]["requestId"], request["id"]);
}

async fn calls(server: &MockServer) -> usize {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.path() == "/v1/messages")
        .count()
}

#[tokio::test]
async fn acp_permission_answers_the_original_prompt_once() {
    bamboo_infrastructure::test_support::within_secs(150, async {
        for allowed in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let workspace = dir.path().canonicalize().unwrap();
            let (server, mut command) =
                tool_fixture(&workspace, "default", "Write", &["acp", "--ask-client"]).await;
            let (mut child, mut client) = connect(&mut command).await;
            let session = client
                .request(2, "session/new", json!({"cwd":workspace,"mcpServers":[]}))
                .await;
            let id = &session["sessionId"];
            client.prompt(json!(3), id, "Run the fixture").await;
            let request = question(&mut client, id).await;
            assert_eq!(calls(&server).await, 1);
            assert!(!workspace.join(TARGET).exists());
            let kind = if allowed { "allow_once" } else { "reject_once" };
            let reply = selected(&request, option(&request, kind));
            client.send(reply.clone()).await;
            let (result, updates) = client.response(json!(3)).await;
            assert_eq!(result["stopReason"], "end_turn");
            let total = json!({"inputTokens":112, "outputTokens":24, "totalTokens":136});
            assert_eq!(result["_meta"]["bamboo/turnUsage"], total);
            assert_eq!(result["usage"], total);
            let tools: Vec<_> = updates
                .iter()
                .map(|u| &u["update"])
                .filter(|u| u.get("toolCallId").is_some())
                .collect();
            assert!(
                tools
                    .iter()
                    .all(|u| u["sessionUpdate"] == "tool_call_update"
                        && u["toolCallId"] == request["params"]["toolCall"]["toolCallId"]),
                "{tools:?}"
            );
            let completed = if allowed { "completed" } else { "failed" };
            assert_eq!(
                tools.iter().filter(|u| u["status"] == completed).count(),
                1,
                "{tools:?}"
            );
            assert!(updates
                .iter()
                .any(|u| u["update"]["content"]["text"] == ANSWER));
            client.send(reply).await;
            client.request(4, "session/list", json!({})).await;
            assert_eq!(calls(&server).await, 2);
            client.prompt(json!(5), id, "One follow-up").await;
            let (follow_up, _) = client.response(json!(5)).await;
            assert_eq!(follow_up["_meta"]["bamboo/turnUsage"]["totalTokens"], 16);
            assert_eq!(follow_up["usage"]["totalTokens"], 152);
            drop(client.input);
            assert!(child.wait().await.unwrap().success());
            assert_eq!(calls(&server).await, 3);
            if allowed {
                assert_eq!(
                    std::fs::read_to_string(workspace.join(TARGET)).unwrap(),
                    MARKER
                );
            } else {
                assert!(!workspace.join(TARGET).exists());
            }
        }
    })
    .await;
}

#[tokio::test]
async fn acp_permission_is_bound_to_one_live_question_even_when_the_tool_id_repeats() {
    bamboo_infrastructure::test_support::within_secs(180, async {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().canonicalize().unwrap();
        let (server, mut command) =
            tool_fixture_count(&workspace, "default", "Write", &["acp", "--ask-client"], 5).await;
        let (mut child, mut client) = connect(&mut command).await;
        let mut old = None;
        for (index, case) in [
            "cancel",
            "foreign",
            "unsupported",
            "cancelled",
            "disconnect",
        ]
        .into_iter()
        .enumerate()
        {
            let key = 10 + index as i64 * 10;
            let session = client
                .request(
                    key,
                    "session/new",
                    json!({"cwd": workspace,"mcpServers":[]}),
                )
                .await;
            let id = &session["sessionId"];
            client.prompt(json!(key + 1), id, "Run the fixture").await;
            let request = question(&mut client, id).await;
            let allow = option(&request, "allow_once");
            match case {
                "cancel" => {
                    old = Some(request.clone());
                    client
                        .send(json!({"method":"session/cancel","params":{"sessionId":id}}))
                        .await;
                    expect_withdrawal(&mut client, &request).await;
                }
                "foreign" => {
                    let previous = old.as_ref().unwrap();
                    assert_ne!(previous["id"], request["id"]);
                    let foreign = option(previous, "allow_once");
                    assert_ne!(foreign, allow);
                    client.send(selected(previous, foreign.clone())).await;
                    client.send(selected(&request, foreign)).await;
                }
                "unsupported" => client
                    .send(
                        json!({"id":request["id"],"error":{"code":-32601,"message":"Unavailable"}}),
                    )
                    .await,
                "cancelled" => client
                    .send(json!({"id":request["id"],"result":{"outcome":{"outcome":"cancelled"}}}))
                    .await,
                "disconnect" => break,
                _ => unreachable!(),
            }
            let (response, updates) = client.response_frame(json!(key + 1)).await;
            assert!(!updates.iter().any(|u| u["update"]["status"] == "completed"));
            if matches!(case, "cancel" | "cancelled") {
                assert_eq!(response["result"]["stopReason"], "cancelled", "{response}");
            } else {
                assert_eq!(response["error"]["code"], -32603, "{response}");
            }
            client.send(selected(&request, allow)).await;
            assert_eq!(calls(&server).await, index + 1);
            assert!(!workspace.join(TARGET).exists());
        }
        drop(client.input);
        assert!(child.wait().await.unwrap().success());
        assert_eq!(calls(&server).await, 5);
        assert!(!workspace.join(TARGET).exists());
    })
    .await;
}

#[tokio::test]
async fn acp_permission_wait_preserves_the_original_prompt_deadline() {
    bamboo_infrastructure::test_support::within_secs(90, async {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().canonicalize().unwrap();
        let (server, mut command) = tool_fixture(
            &workspace,
            "default",
            "Write",
            &["acp", "--ask-client", "--timeout", "20"],
        )
        .await;
        let (mut child, mut client) = connect(&mut command).await;
        let session = client
            .request(2, "session/new", json!({"cwd":workspace,"mcpServers":[]}))
            .await;
        client
            .prompt(json!(3), &session["sessionId"], "Run the fixture")
            .await;
        let request = question(&mut client, &session["sessionId"]).await;
        expect_withdrawal(&mut client, &request).await;
        let (response, _) = client.response_frame(json!(3)).await;
        assert_eq!(response["result"]["stopReason"], "cancelled", "{response}");
        client
            .send(selected(&request, option(&request, "allow_once")))
            .await;
        client.request(4, "session/list", json!({})).await;
        drop(client.input);
        assert!(child.wait().await.unwrap().success());
        assert_eq!(calls(&server).await, 1);
        assert!(!workspace.join(TARGET).exists());
    })
    .await;
}

#[tokio::test]
async fn acp_permission_rechecks_the_selected_roots_after_the_editor_answers() {
    bamboo_infrastructure::test_support::within_secs(90, async {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let workspace = root.join("workspace");
        let extra = root.join("extra");
        std::fs::create_dir(&extra).unwrap();
        let (server, mut command) =
            tool_fixture(&workspace, "default", "Write", &["acp", "--ask-client"]).await;
        command
            .arg("--read-root")
            .arg(&workspace)
            .arg("--read-root")
            .arg(&extra);
        let (mut child, mut client) = connect(&mut command).await;
        let session = client
            .request(
                2,
                "session/new",
                json!({"cwd":workspace,"additionalDirectories":[extra],"mcpServers":[]}),
            )
            .await;
        client
            .prompt(json!(3), &session["sessionId"], "Run the fixture")
            .await;
        let request = question(&mut client, &session["sessionId"]).await;
        std::fs::rename(&extra, root.join("old")).unwrap();
        std::fs::create_dir(&extra).unwrap();
        client
            .send(selected(&request, option(&request, "allow_once")))
            .await;
        let (response, _) = client.response_frame(json!(3)).await;
        assert_eq!(response["error"]["code"], -32603, "{response}");
        drop(client.input);
        assert!(child.wait().await.unwrap().success());
        assert_eq!(calls(&server).await, 1);
        assert!(!workspace.join(TARGET).exists());
    })
    .await;
}
