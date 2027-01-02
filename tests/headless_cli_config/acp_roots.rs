//! Real ACP stdio, a disposable Project registry, and private synthetic files.
use super::*;
use bamboo_infrastructure::test_support::within_secs;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};

fn acp(home: &Path, server: &MockServer) -> Command {
    let mut command = bamboo(home);
    gateway_environment(&mut command, "anthropic", &format!("{}/v1/", server.uri()));
    command.args(["acp", "--provider", "anthropic", "--model", MODEL]);
    command
}

async fn refused(client: &mut Client, params: Value) {
    client
        .send(json!({"id":51,"method":"session/new","params":params}))
        .await;
    let (reply, updates) = client.response_frame(json!(51)).await;
    assert_eq!(reply["error"]["code"], -32602, "{reply}");
    assert!(updates.is_empty());
    assert!(!reply.to_string().contains("hidden-neighbor"));
}

async fn stop(mut process: tokio::process::Child, client: Client) {
    drop(client.input);
    assert!(process.wait().await.unwrap().success());
}

#[tokio::test]
async fn project_identity_is_host_selected_and_rechecked_before_dispatch() {
    within_secs(150, projects(false)).await;
}

#[tokio::test]
async fn isolated_acp_reads_only_the_pinned_project_and_observes_revocation() {
    within_secs(150, projects(true)).await;
}

async fn projects(isolated: bool) {
    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path().canonicalize().unwrap();
    let data = home.join("bamboo");
    let shared = home.join("shared");
    let foreign = home.join("foreign");
    let extra = home.join("extra");
    for path in [&data, &shared, &foreign, &extra] {
        fs::create_dir(path).unwrap();
    }
    let registry = bamboo_projects::ProjectStore::open(&data).unwrap();
    let project = registry
        .create_with_project_path(
            "chosen-427",
            None,
            shared.to_string_lossy(),
            vec![bamboo_domain::WorkspaceBinding::path_only(
                extra.to_string_lossy(),
            )],
        )
        .unwrap();
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/v1").await;
    Mock::given(path("/v1/messages"))
        .respond_with(anthropic_stream())
        .expect(2)
        .mount(&server)
        .await;
    let request = json!({"cwd":shared,"mcpServers":[]});
    let (process, mut client) = connect(&mut acp(&home, &server)).await;
    refused(&mut client, request.clone()).await;
    registry
        .create_with_project_path(
            "hidden-neighbor",
            None,
            shared.to_string_lossy(),
            vec![bamboo_domain::WorkspaceBinding::path_only(
                foreign.to_string_lossy(),
            )],
        )
        .unwrap();
    refused(&mut client, request.clone()).await;
    stop(process, client).await;

    let mut command = acp(&home, &server);
    if isolated {
        command.arg("--isolated");
    }
    command.arg("--project-id").arg(project.id.as_str());
    for path in [&shared, &extra, &foreign] {
        command.arg("--read-root").arg(path);
    }
    let (process, mut client) = connect(&mut command).await;
    refused(&mut client, json!({"cwd":foreign,"mcpServers":[]})).await;
    refused(
        &mut client,
        json!({"cwd":shared,"additionalDirectories":[extra,foreign],"mcpServers":[]}),
    )
    .await;
    let mut setup = json!({"cwd":shared,"additionalDirectories":[extra],"mcpServers":[]});
    if isolated {
        let mut forged = setup.clone();
        forged["_meta"] = json!({"dubhive":{"projectId":"wrong"}});
        refused(&mut client, forged).await;
        setup["_meta"] = json!({"dubhive":{"projectId":project.id}});
    }
    let start = client.request(2, "session/new", setup).await;
    if isolated {
        assert_eq!(start["_meta"]["dubhive"]["projectId"], project.id.as_str());
    }
    let sid = &start["sessionId"];
    for id in [3, 4] {
        client
            .prompt(json!(id), sid, &format!("bound turn {id}"))
            .await;
        assert_eq!(client.response(json!(id)).await.0["stopReason"], "end_turn");
    }
    for call in server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.path() == "/v1/messages")
    {
        let body = String::from_utf8_lossy(&call.body);
        assert!(
            body.contains(project.id.as_str()),
            "missing Project identity"
        );
        assert!(!body.contains("hidden-neighbor"));
    }
    let pending = client.request(5, "session/new", request.clone()).await;
    let current = registry.get(&project.id).unwrap();
    registry.archive(&project.id, current.revision).unwrap();
    refused(&mut client, request).await;
    for handle in [sid, &pending["sessionId"]] {
        client.prompt(json!(6), handle, "revoked").await;
        let (reply, updates) = client.response_frame(json!(6)).await;
        assert_eq!(reply["error"]["code"], -32602, "{reply}");
        assert!(updates.is_empty());
    }
    stop(process, client).await;
}

#[tokio::test]
async fn read_uses_only_selected_roots_and_preserves_the_default() {
    within_secs(180, reads()).await;
}

async fn reads() {
    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path().canonicalize().unwrap();
    let cwd = home.join("folder");
    let extra = home.join("folder-next");
    let foreign = home.join("another");
    for dir in [&cwd, &extra, &foreign] {
        fs::create_dir(dir).unwrap();
    }
    let inside = cwd.join("inside.txt");
    let adjacent = extra.join("sample-137.txt");
    fs::write(&inside, "inside-612").unwrap();
    fs::write(&adjacent, "adjacent-735").unwrap();
    let targets = [
        inside,
        adjacent.clone(),
        extra.clone(),
        adjacent.clone(),
        extra.clone(),
        adjacent,
    ];
    let count = AtomicUsize::new(0);
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/v1").await;
    Mock::given(path("/v1/messages")).respond_with(move |_: &wiremock::Request| {
        let index=count.fetch_add(1,Ordering::SeqCst);
        if index.is_multiple_of(2) {
            anthropic_counted_stream(20,2,"tool_use",
                json!({"type":"tool_use","id":format!("toolu_read_{index}"),"name":"Read","input":{}}),
                json!({"type":"input_json_delta","partial_json":json!({"file_path":targets[index/2]}).to_string()}))
        } else { anthropic_stream() }
    }).expect(12).mount(&server).await;
    let request = json!({"cwd":cwd,"mcpServers":[]});
    let expanded = json!({"cwd":cwd,"additionalDirectories":[extra],"mcpServers":[]});
    let (process, mut client) = connect(
        acp(&home, &server)
            .arg("--read-root")
            .arg(&cwd)
            .arg("--read-root")
            .arg(&extra),
    )
    .await;
    assert!(client.capabilities["sessionCapabilities"]["additionalDirectories"].is_object());
    refused(&mut client, json!({"cwd":foreign,"mcpServers":[]})).await;
    for roots in [
        json!([extra, foreign]),
        json!([extra, extra]),
        json!(["relative"]),
        json!([cwd]),
        json!([extra.join("../another")]),
    ] {
        refused(
            &mut client,
            json!({"cwd":cwd,"mcpServers":[],"additionalDirectories":roots}),
        )
        .await;
    }
    let a = client.request(2, "session/new", request.clone()).await;
    let b = client.request(3, "session/new", expanded.clone()).await;
    let list = client.request(4, "session/list", json!({})).await;
    assert_eq!(list["sessions"].as_array().unwrap().len(), 2);
    assert!(list["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["sessionId"] == b["sessionId"]
            && row["additionalDirectories"] == json!([extra])));
    for (i, handle, expected) in [
        (5, &a, "inside-612"),
        (6, &a, ""),
        (7, &a, ""),
        (8, &b, "adjacent-735"),
        (9, &b, "sample-137.txt"),
    ] {
        client
            .prompt(json!(i), &handle["sessionId"], &format!("read sample {i}"))
            .await;
        let (reply, updates) = client.response(json!(i)).await;
        assert_eq!(reply["stopReason"], "end_turn");
        let status = updates
            .iter()
            .find(|u| u["update"]["sessionUpdate"] == "tool_call_update")
            .unwrap()["update"]["status"]
            .clone();
        let requests = server.received_requests().await.unwrap();
        let last = requests
            .iter()
            .rev()
            .find(|r| r.url.path() == "/v1/messages")
            .unwrap();
        let visible = String::from_utf8_lossy(&last.body);
        if expected.is_empty() {
            assert_eq!(status, "failed", "turn {i}");
            assert!(
                !visible.contains("adjacent-735")
                    && !json!(updates).to_string().contains("adjacent-735")
            );
        } else {
            assert_eq!(status, "completed", "turn {i}");
            assert!(visible.contains(expected));
        }
    }
    stop(process, client).await;
    let (process, mut client) = connect(&mut acp(&home, &server)).await;
    refused(&mut client, expanded).await;
    let first = client.request(10, "session/new", request).await;
    client
        .prompt(json!(11), &first["sessionId"], "compatibility")
        .await;
    let (_, updates) = client.response(json!(11)).await;
    assert!(json!(updates).to_string().contains("adjacent-735"));
    stop(process, client).await;
}

#[tokio::test]
async fn private_resume_requires_the_original_read_roots() {
    within_secs(150, async {
        let fixture=tempfile::tempdir().unwrap();
        let home=fixture.path().canonicalize().unwrap();
        let cwd=home.join("folder");
        let extra=home.join("more");
        fs::create_dir(&cwd).unwrap();
        fs::create_dir(&extra).unwrap();
        let job=super::resume::private_dir(&home);
        let server=MockServer::start().await;
        mount_anthropic_catalog(&server,"/v1").await;
        Mock::given(path("/v1/messages")).respond_with(anthropic_stream()).expect(2).mount(&server).await;
        let launch=|| super::resume::persistent(&home,job.path(),&server);
        let scoped=|| {
            let mut command=launch();
            command.arg("--read-root").arg(&cwd).arg("--read-root").arg(&extra);
            command
        };
        let (process, mut client)=connect(&mut scoped()).await;
        let mut setup=json!({"cwd":cwd,"additionalDirectories":[extra],"mcpServers":[]});
        let session=client.request(2,"session/new",setup.clone()).await;
        let sid=&session["sessionId"];
        client.prompt(json!(3),sid,"original").await;
        assert_eq!(client.response(json!(3)).await.0["stopReason"],"end_turn");
        stop(process,client).await;

        let checkpoint=job.path().join(format!("{}.json",sid.as_str().unwrap()));
        let saved=fs::read(&checkpoint).unwrap();
        for mut command in [launch(), scoped()] {
            let (process, mut client)=connect(&mut command).await;
            client.send(json!({"id":4,"method":"session/resume","params":{"sessionId":sid,"cwd":cwd,"mcpServers":[]}})).await;
            assert_eq!(client.response_frame(json!(4)).await.0["error"]["code"],-32002);
            assert_eq!(fs::read(&checkpoint).unwrap(),saved);
            stop(process,client).await;
        }
        let (process,mut client)=connect(&mut scoped()).await;
        setup["sessionId"]=sid.clone();
        client.request(5,"session/resume",setup).await;
        client.prompt(json!(6),sid,"continue").await;
        assert_eq!(client.response(json!(6)).await.0["stopReason"],"end_turn");
        stop(process,client).await;
    }).await;
}

#[tokio::test]
async fn ordinary_confined_sessions_reuse_the_execution_directory_only() {
    within_secs(120, async {
        let fixture = tempfile::tempdir().unwrap();
        let home = fixture.path().canonicalize().unwrap();
        let requested = home.join("client");
        let confined = home.join("host");
        fs::create_dir(&requested).unwrap();
        fs::create_dir(&confined).unwrap();
        let server = MockServer::start().await;
        mount_anthropic_catalog(&server, "/v1").await;
        Mock::given(path("/v1/messages"))
            .respond_with(anthropic_stream())
            .expect(2)
            .mount(&server)
            .await;
        let mut command = acp(&home, &server);
        command.env("BAMBOO_WORKSPACE_ROOT", &confined);
        let create = json!({"cwd":requested,"mcpServers":[]});
        let (process, mut client) = connect(&mut command).await;
        let session = client.request(2, "session/new", create.clone()).await;
        let actual = bamboo_agent_core::workspace_state::preview_pin_workspace_path(
            &requested, &confined, true,
        );
        assert!(!actual.exists());
        for id in [3, 4] {
            client
                .prompt(
                    json!(id),
                    &session["sessionId"],
                    &format!("confined question {id}"),
                )
                .await;
            assert_eq!(client.response(json!(id)).await.0["stopReason"], "end_turn");
            assert!(actual.is_dir());
        }
        stop(process, client).await;
        let (process, mut client) = connect(
            acp(&home, &server)
                .env("BAMBOO_WORKSPACE_ROOT", &confined)
                .arg("--read-root")
                .arg(&requested),
        )
        .await;
        refused(&mut client, create).await;
        stop(process, client).await;
    })
    .await;
}
