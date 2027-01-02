//! Trusted appends affect one handle and never become chat history.
use super::*;
use bamboo_infrastructure::test_support::within_secs;
use std::fs;

const MARKER: &str = "Use metric units for amber-620.";

async fn reject(client: &mut Client, method: &str, params: Value) {
    client
        .send(json!({"id":40,"method":method,"params":params}))
        .await;
    let (reply, updates) = client.response_frame(json!(40)).await;
    assert_eq!(reply["error"]["code"], -32602, "{reply}");
    assert!(updates.is_empty());
    assert!(!reply.to_string().contains(MARKER));
}

async fn turn(client: &mut Client, id: u32, session: &Value) {
    client
        .prompt(json!(id), session, &format!("Distance question {id}"))
        .await;
    let (result, _) = client.response(json!(id)).await;
    assert_eq!(result["stopReason"], "end_turn");
}

#[tokio::test]
async fn only_approved_appends_reach_one_session_without_rewriting_host_defaults() {
    within_secs(150, exercise()).await;
}

async fn exercise() {
    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path().canonicalize().unwrap();
    let workspace = home.join("project");
    fs::create_dir(&workspace).unwrap();
    let directory = super::resume::private_dir(&home);
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/v1").await;
    Mock::given(path("/v1/messages"))
        .respond_with(anthropic_stream())
        .expect(5)
        .mount(&server)
        .await;
    let artifacts = home.join("artifacts");
    let launch = || {
        let mut command = super::resume::persistent(&home, directory.path(), &server);
        command.arg("--artifacts-dir").arg(&artifacts);
        command
    };
    let create = json!({"cwd":workspace,"mcpServers":[]});
    let text = json!({"type":"text","text":MARKER});
    let append =
        json!({"mode":"append","content":[text,{"type":"text","text":"Round to two places."}]});
    let mut with = create.clone();
    with["systemPrompt"] = append.clone();

    let (mut process, mut client) = connect(&mut launch()).await;
    assert!(client.capabilities["sessionCapabilities"]
        .get("systemPrompt")
        .is_none());
    reject(&mut client, "session/new", with.clone()).await;
    drop(client.input);
    assert!(process.wait().await.unwrap().success());

    let (mut process, mut client) = connect(launch().arg("--allow-system-prompt")).await;
    let capability = &client.capabilities["sessionCapabilities"]["systemPrompt"];
    assert!(capability.is_object() && capability["mode"].is_null());
    for invalid in [
        json!({"mode":"override","content":[text]}),
        json!({"mode":"_other","content":[text]}),
        json!({"mode":"append","content":[]}),
        json!({"mode":"append","content":[text,{"type":"text","text":"  "}]}),
        json!({"mode":"append","content":[text,{"type":"text","text":"a\u{0}b"}]}),
        json!({"mode":"append","content":[text,{"type":"resource_link","uri":"urn:x","name":"note"}]}),
        json!({"mode":"append","content":vec![text.clone();17]}),
        json!({"mode":"append","content":[{"type":"text","text":"é".repeat(4096)},text]}),
    ] {
        let mut bad = create.clone();
        bad["systemPrompt"] = invalid;
        reject(&mut client, "session/new", bad).await;
    }
    let list = client.request(2, "session/list", json!({})).await;
    assert_eq!(list["sessions"], json!([]));
    let a = client.request(3, "session/new", with).await;
    let b = client.request(4, "session/new", create).await;
    let sid = &a["sessionId"];
    turn(&mut client, 5, sid).await;
    turn(&mut client, 6, &b["sessionId"]).await;
    turn(&mut client, 7, sid).await;
    drop(client.input);
    assert!(process.wait().await.unwrap().success());

    let mut resume = json!({"sessionId":sid,"cwd":workspace,"mcpServers":[]});
    let record = directory
        .path()
        .join(format!("{}.json", sid.as_str().unwrap()));
    let saved = fs::read(&record).unwrap();
    resume["systemPrompt"] = append;
    let (mut process, mut client) = connect(&mut launch()).await;
    reject(&mut client, "session/resume", resume.clone()).await;
    assert_eq!(fs::read(&record).unwrap(), saved);
    resume["systemPrompt"] = Value::Null;
    client.request(8, "session/resume", resume.clone()).await;
    turn(&mut client, 9, sid).await;
    drop(client.input);
    assert!(process.wait().await.unwrap().success());

    let (mut process, mut client) = connect(launch().arg("--allow-system-prompt")).await;
    resume["systemPrompt"] = json!({"mode":"append","content":[text]});
    client.request(10, "session/resume", resume).await;
    turn(&mut client, 11, sid).await;
    drop(client.input);
    assert!(process.wait().await.unwrap().success());

    let calls: Vec<Value> = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|request| request.url.path() == "/v1/messages")
        .map(|request| request.body_json().unwrap())
        .collect();
    assert_eq!(calls.len(), 5);
    for (request, count) in calls.iter().zip([1, 0, 1, 0, 1]) {
        assert_eq!(request["system"].to_string().matches(MARKER).count(), count);
        assert_eq!(request.to_string().matches(MARKER).count(), count);
        assert!(request["system"]
            .to_string()
            .contains("BAMBOO_CORE_DIRECTIVES_START"));
    }
    // Native Inbox follow-ups have different capabilities from the first
    // direct prompt. Compare like turns with and without an append.
    assert_eq!(calls[0]["tools"], calls[1]["tools"]);
    assert_eq!(calls[2]["tools"], calls[3]["tools"]);
    assert_eq!(calls[4]["tools"], calls[3]["tools"]);
    assert!(calls[0]["system"]
        .to_string()
        .contains("Round to two places."));
    assert!(!calls[4].to_string().contains("Round to two places."));
    assert!(calls[3]["messages"]
        .to_string()
        .contains("Distance question 5"));
    let mut markers = 0;
    for file in fs::read_dir(artifacts).unwrap() {
        let file = file.unwrap();
        if file.path().extension().is_some_and(|ext| ext == "jsonl") {
            markers += 1;
            assert!(!fs::read_to_string(file.path()).unwrap().contains(MARKER));
        }
    }
    assert!(markers >= 4);
}
