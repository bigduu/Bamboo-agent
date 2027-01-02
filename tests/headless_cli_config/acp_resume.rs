//! Native ACP continuation across independent processes with a local provider.
use super::*;
use bamboo_infrastructure::test_support::within_secs;
use std::fs;

pub(super) fn private_dir(home: &Path) -> tempfile::TempDir {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
    builder.tempdir_in(home).unwrap()
}

pub(super) fn persistent(home: &Path, directory: &Path, server: &MockServer) -> Command {
    let mut command = bamboo(home);
    gateway_environment(&mut command, "anthropic", &format!("{}/v1/", server.uri()));
    command
        .args([
            "acp",
            "--provider",
            "anthropic",
            "--model",
            MODEL,
            "--session-dir",
        ])
        .arg(directory);
    command
}

async fn denied(client: &mut Client, sid: &Value, cwd: &Path) {
    client
        .send(json!({"id":20, "method":"session/resume",
        "params":{"sessionId":sid,"cwd":cwd,"mcpServers":[]}}))
        .await;
    let (frame, updates) = client.response_frame(json!(20)).await;
    assert!(updates.is_empty());
    assert!(frame.get("error").is_some(), "{frame}");
}

#[tokio::test]
async fn persistent_acp_resumes_native_history_only_from_its_private_directory_and_workspace() {
    within_secs(120, async {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let cwd = home.join("workspace");
        fs::create_dir(&cwd).unwrap();
        let private = private_dir(&home);
        let dir = private.path();
        let server = MockServer::start().await;
        mount_anthropic_catalog(&server, "/v1").await;
        Mock::given(path("/v1/messages"))
            .respond_with(anthropic_counted_stream(
                12,
                1,
                "end_turn",
                json!({"type":"text","text":""}),
                json!({"type":"text_delta","text":"native reply"}),
            ))
            .expect(3)
            .mount(&server)
            .await;
        let launch = || persistent(&home, dir, &server);
        let (mut process, mut client) = connect(&mut launch()).await;
        assert_eq!(
            client.capabilities["sessionCapabilities"]["resume"],
            json!({})
        );
        let first = client
            .request(2, "session/new", json!({"cwd":cwd,"mcpServers":[]}))
            .await;
        let sid = &first["sessionId"];
        client.prompt(json!(3), sid, "remember alpha-5471").await;
        let (reply, _) = client.response(json!(3)).await;
        assert_eq!(reply["stopReason"], "end_turn");
        assert_eq!(reply["usage"]["totalTokens"], 13);
        let record = dir.join(format!("{}.json", sid.as_str().unwrap()));
        let checkpoint = || serde_json::from_slice::<Value>(&fs::read(&record).unwrap()).unwrap();
        let original = checkpoint();
        assert_eq!(&original["id"], sid);
        assert!(original["native"].is_string());
        let conflict = run_to_exit(launch().arg("--isolated")).await;
        assert!(!conflict.status.success());
        assert!(String::from_utf8_lossy(&conflict.stderr).contains("already in use"));
        drop(client.input);
        assert!(process.wait().await.unwrap().success());
        assert!(!home.join("bamboo/sessions-index.sqlite3").exists());
        assert!(!home.join("bamboo/sessions").exists());

        let switched =
            run_to_exit(launch().env("BAMBOO_DATA_DIR", home.join("other-settings"))).await;
        assert!(!switched.status.success());
        assert!(!home.join("other-settings").exists());
        let output = dir.join("public");
        let exported = run_to_exit(launch().arg("--artifacts-dir").arg(&output)).await;
        assert!(!exported.status.success());
        assert!(!output.exists());

        let (mut process, mut client) = connect(launch().args(["--permission-mode", "plan"])).await;
        denied(&mut client, sid, &cwd).await;
        drop(client.input);
        assert!(process.wait().await.unwrap().success());

        let (mut process, mut client) = connect(launch().arg("--isolated")).await;
        let page = client.request(2, "session/list", json!({})).await;
        assert_eq!(page["sessions"], json!([]));
        let different = home.join("other-workspace");
        fs::create_dir(&different).unwrap();
        denied(&mut client, sid, &different).await;
        denied(&mut client, sid, dir).await;
        denied(&mut client, &json!("../invalid"), &cwd).await;
        denied(&mut client, &json!(uuid::Uuid::new_v4()), &cwd).await;
        // The same canonical root can be re-created by a checkout manager.
        fs::remove_dir_all(&cwd).unwrap();
        fs::create_dir(&cwd).unwrap();
        client
            .send(json!({"id":3, "method":"session/resume",
            "params":{"sessionId":sid,"cwd":cwd.join("."),"mcpServers":[]}}))
            .await;
        let (resumed, updates) = client.response(json!(3)).await;
        assert_eq!(resumed["configOptions"], first["configOptions"]);
        assert!(updates.is_empty(), "resume must not replay messages");
        denied(&mut client, sid, &cwd).await;
        client.prompt(json!(4), sid, "continue beta-6882").await;
        let (reply, _) = client.response(json!(4)).await;
        assert_eq!(reply["stopReason"], "end_turn");
        assert_eq!(reply["usage"]["totalTokens"], 26);
        assert_eq!(checkpoint()["native"], original["native"]);
        client
            .request(5, "session/close", json!({"sessionId":sid}))
            .await;
        let conflict = run_to_exit(&mut launch()).await;
        assert!(!conflict.status.success());
        assert!(String::from_utf8_lossy(&conflict.stderr).contains("already in use"));
        drop(client.input);
        assert!(process.wait().await.unwrap().success());

        // Return to the short form with the same settings selected explicitly.
        let (mut process, mut client) = connect(
            launch()
                .env("BAMBOO_DATA_DIR", home.join("wrong-home"))
                .arg("--data-dir")
                .arg(home.join("bamboo")),
        )
        .await;
        client
            .send(json!({"id":2, "method":"session/resume",
            "params":{"sessionId":sid,"cwd":cwd,"mcpServers":[]}}))
            .await;
        let (_, updates) = client.response(json!(2)).await;
        assert!(updates.is_empty());
        client.prompt(json!(3), sid, "finish gamma-9012").await;
        let (reply, _) = client.response(json!(3)).await;
        assert_eq!(reply["stopReason"], "end_turn");
        assert_eq!(reply["usage"]["totalTokens"], 39);
        client
            .request(4, "session/close", json!({"sessionId":sid}))
            .await;
        let mut damaged = checkpoint();
        assert_eq!(&damaged["id"], sid);
        assert_eq!(damaged["native"], original["native"]);
        damaged["native"] = json!(uuid::Uuid::new_v4());
        fs::write(&record, damaged.to_string()).unwrap();
        denied(&mut client, sid, &cwd).await;
        fs::write(&record, b"{").unwrap();
        denied(&mut client, sid, &cwd).await;
        drop(client.input);
        assert!(process.wait().await.unwrap().success());
        assert!(!home.join("wrong-home").exists());
        assert!(!home.join("bamboo/sessions-index.sqlite3").exists());
        assert!(!home.join("bamboo/sessions").exists());

        let other = private_dir(&home);
        let (mut process, mut client) =
            connect(&mut persistent(&home, other.path(), &server)).await;
        denied(&mut client, sid, &cwd).await;
        drop(client.input);
        assert!(process.wait().await.unwrap().success());
        let requests = server.received_requests().await.unwrap();
        let bodies: Vec<_> = requests
            .iter()
            .filter(|r| r.url.path() == "/v1/messages")
            .map(|r| String::from_utf8_lossy(&r.body))
            .collect();
        let inputs = [
            "remember alpha-5471",
            "continue beta-6882",
            "finish gamma-9012",
        ];
        assert_eq!(bodies.len(), inputs.len());
        for (turn, body) in bodies.iter().enumerate() {
            assert_eq!(body.matches("native reply").count(), turn);
            for input in &inputs[..=turn] {
                assert_eq!(body.matches(input).count(), 1);
            }
        }
    })
    .await;
}

#[tokio::test]
async fn persistent_acp_never_replays_an_interrupted_turn_or_pending_child_on_restart() {
    within_secs(120, async {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let cwd = home.join("checkout");
        fs::create_dir(&cwd).unwrap();
        let dir = private_dir(&home);
        let runtime = dir.path().join("runtime");
        let server = MockServer::start().await;
        mount_anthropic_catalog(&server, "/v1").await;
        let (started, mut pending) = tokio::sync::mpsc::unbounded_channel();
        Mock::given(path("/v1/messages"))
            .and(body_string_contains("interrupted input"))
            .respond_with(move |_: &wiremock::Request| {
                let _ = started.send(());
                anthropic_stream().set_delay(Duration::from_secs(120))
            })
            .with_priority(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(path("/v1/messages"))
            .respond_with(anthropic_stream())
            .with_priority(2)
            .expect(1)
            .mount(&server)
            .await;
        let launch = || persistent(&home, dir.path(), &server);
        let (mut process, mut client) = connect(&mut launch()).await;
        let first = client
            .request(2, "session/new", json!({"cwd":cwd,"mcpServers":[]}))
            .await;
        let sid = &first["sessionId"];
        client.prompt(json!(3), sid, "committed input").await;
        assert_eq!(client.response(json!(3)).await.0["stopReason"], "end_turn");
        let checkpoint = dir.path().join(format!("{}.json", sid.as_str().unwrap()));
        assert!(checkpoint.is_file());
        client.prompt(json!(4), sid, "interrupted input").await;
        pending.recv().await.unwrap();
        process.kill().await.unwrap();
        drop(client);
        assert!(!checkpoint.exists());

        // A previously accepted child is normally recovered on Host startup.
        // A new ACP process must leave it untouched even with an invalid sid.
        let parent = Session::new("pending-parent", MODEL);
        let mut child = Session::new_child("pending-child", parent.id.clone(), MODEL, "pending");
        child.add_message(Message::system("isolated child"));
        child.add_message(Message::user("old child task"));
        child.set_last_run_status("pending");
        child.advance_child_launch_generation().unwrap();
        child.mark_child_auto_run_launch_intent();
        // Simulate a separate host that has fully exited. Flushing alone
        // leaves a worker holding SQLite handles until its runtime drops.
        // It must not remove WAL files during the next host's directory scan.
        let host = runtime.clone();
        let child_id = child.id.clone();
        tokio::task::spawn_blocking(move || {
            let executor = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            executor.block_on(async {
                let store = bamboo_storage::SessionStoreV2::for_test(&host).await;
                store.save_session(&parent).await.unwrap();
                store.save_session(&child).await.unwrap();
                store.flush_search_index().await;
            });
        })
        .await
        .unwrap();
        let (mut process, mut client) = connect(&mut launch()).await;
        denied(&mut client, sid, &cwd).await;
        drop(client.input);
        assert!(process.wait().await.unwrap().success());
        let store = bamboo_storage::SessionStoreV2::for_test(&runtime).await;
        let saved = store.load_session(&child_id).await.unwrap().unwrap();
        assert_eq!(saved.recoverable_child_launch_generation(), Some(1));
    })
    .await;
}

#[tokio::test]
async fn persistent_acp_requires_an_explicit_private_root_outside_personal_storage() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().canonicalize().unwrap();
    let dir = private_dir(&home);
    let conflict = run_to_exit(
        bamboo(&home)
            .args(["acp", "--session-dir"])
            .arg(dir.path())
            .arg("--protect-workspace-originals")
            .arg(&home),
    )
    .await;
    assert_eq!(conflict.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&conflict.stderr).contains("--protect-workspace-originals"));
    let personal = home.join("bamboo");
    fs::create_dir(&personal).unwrap();
    #[cfg(unix)]
    fs::set_permissions(
        &personal,
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .unwrap();
    let invalid = private_dir(&home);
    fs::write(invalid.path().join("existing"), b"private").unwrap();
    let mut unsafe_paths = vec![
        personal.clone(),
        home.join("missing"),
        "relative".into(),
        invalid.path().to_owned(),
    ];
    #[cfg(unix)]
    let target = private_dir(&home);
    #[cfg(unix)]
    {
        let link = home.join("link");
        std::os::unix::fs::symlink(target.path(), &link).unwrap();
        fs::set_permissions(
            dir.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        unsafe_paths.extend([dir.path().to_owned(), link]);
    }
    for flags in [
        &["acp", "--session-dir"][..],
        &["acp", "--isolated", "--session-dir"],
    ] {
        for path in &unsafe_paths {
            let rejected = run_to_exit(bamboo(&home).args(flags).arg(path)).await;
            assert!(!rejected.status.success());
            assert!(String::from_utf8_lossy(&rejected.stderr).contains("private ACP"));
        }
    }
    assert!(fs::read_dir(&personal).unwrap().next().is_none());
    assert!(fs::read_dir(dir.path()).unwrap().next().is_none());
    assert_eq!(fs::read_dir(invalid.path()).unwrap().count(), 1);
}
