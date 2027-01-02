//! Exercise isolated ACP against disposable homes and a local provider.
use super::*;

#[tokio::test]
async fn acp_isolated_rejects_ephemeral_originals_and_missing_temporary_storage() {
    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path();
    let unavailable = home.join("file");
    std::fs::write(&unavailable, b"occupied").unwrap();
    let conflict = run_to_exit(
        bamboo(home)
            .args(["acp", "--isolated", "--protect-workspace-originals"])
            .arg(home),
    )
    .await;
    assert_eq!(conflict.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&conflict.stderr);
    assert!(stderr.contains("--isolated") && stderr.contains("--protect-workspace-originals"));
    let failed = run_to_exit(
        bamboo(home)
            .env("TMPDIR", &unavailable)
            .env("TEMP", &unavailable)
            .env("TMP", &unavailable)
            .args(["acp", "--isolated"]),
    )
    .await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("create isolated ACP storage"));
    assert!(!home.join("bamboo/sessions-index.sqlite3").exists());
}

#[tokio::test]
async fn acp_isolated_leaves_a_running_hosts_deployment_untouched() {
    let _key = bamboo_config::encryption::set_test_encryption_key(ENCRYPTION_KEY);
    let fixture = tempfile::tempdir().unwrap();
    let data = fixture.path().join("bamboo");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(
        data.join("config.json"),
        json!({
            "cluster_fabric": {"nodes": [{
                "id":"local-worker", "label":"local-worker", "placement":{"type":"local"},
                "state":{"status":"running","worker_id":"another-host"}
            }]}
        })
        .to_string(),
    )
    .unwrap();
    let before = bamboo_config::ConfigFacade::open_or_migrate(&data)
        .unwrap()
        .registry()
        .cluster_fabric
        .snapshot();
    let node = before.data.0.node("local-worker").unwrap();
    assert_eq!(
        node.state.as_ref().unwrap().status,
        bamboo_config::NodeStatus::Running
    );
    let server = MockServer::start().await;
    let mut command = bamboo(fixture.path());
    gateway_environment(&mut command, "anthropic", &format!("{}/v1/", server.uri()));
    run(command.args([
        "acp",
        "--isolated",
        "--provider",
        "anthropic",
        "--model",
        MODEL,
    ]))
    .await;
    let after = bamboo_config::ConfigFacade::open_or_migrate(&data)
        .unwrap()
        .registry()
        .cluster_fabric
        .snapshot();
    assert_eq!(after.revision, before.revision);
    assert_eq!(after.data.0.node("local-worker"), Some(node));
}

#[tokio::test]
async fn acp_isolated_excludes_the_personal_home_from_output_recovery() {
    check_recovery_exclusion(None).await;
}

#[tokio::test]
async fn acp_session_dir_excludes_the_personal_home_from_output_recovery() {
    let job = super::resume::private_dir(&std::env::temp_dir());
    check_recovery_exclusion(Some(job.path())).await;
}

async fn check_recovery_exclusion(session_dir: Option<&Path>) {
    tokio::time::timeout(Duration::from_secs(45), async {
        let fixture = tempfile::tempdir().unwrap();
        let home = fixture.path().canonicalize().unwrap();
        let workspace = home.join("workspace");
        let recovery = home.join("bamboo/recovery");
        std::fs::create_dir(&workspace).unwrap();
        std::fs::create_dir_all(&recovery).unwrap();
        let server = MockServer::start().await;
        let mut command = bamboo(&home);
        gateway_environment(&mut command, "anthropic", &format!("{}/v1/", server.uri()));
        command.arg("acp");
        if let Some(path) = session_dir {
            command.arg("--session-dir").arg(path);
        } else {
            command.arg("--isolated");
        }
        let (mut process, mut client) = connect(
            command
                .args([
                    "--provider",
                    "anthropic",
                    "--model",
                    MODEL,
                    "--recovery-dir",
                ])
                .arg(&recovery)
                .arg("--recovery-root")
                .arg(&workspace),
        )
        .await;
        let session = client
            .request(
                2,
                "session/new",
                json!({"cwd": workspace, "mcpServers": []}),
            )
            .await;
        client
            .prompt(json!(3), &session["sessionId"], "Never submitted")
            .await;
        let (frame, _) = client.response_frame(json!(3)).await;
        assert!(frame["error"]["data"]["detail"]
            .as_str()
            .unwrap()
            .contains("outside host data"));
        drop(client.input);
        assert!(process.wait().await.unwrap().success());
        assert!(std::fs::read_dir(recovery).unwrap().next().is_none());
        assert!(!server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .any(|request| request.method == "POST"));
    })
    .await
    .expect("rejected output recovery must finish");
}

#[tokio::test]
async fn acp_isolated_uses_saved_provider_without_opening_personal_sessions() {
    tokio::time::timeout(Duration::from_secs(90), isolated_connections())
        .await
        .expect("isolated ACP connections must finish");
}

async fn isolated_connections() {
    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path().canonicalize().unwrap();
    let data = home.join("bamboo");
    let workspace = home.join("project");
    let scratch = home.join("scratch");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::create_dir(&scratch).unwrap();
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/custom/v1/chat/completions"))
        .and(header("authorization", format!("Bearer {KEY}").as_str()))
        .and(body_partial_json(json!({"model": MODEL})))
        .respond_with(openai_stream())
        .expect(3)
        .mount(&server)
        .await;
    run(bamboo(&home).args([
        "init",
        "--non-interactive",
        "--provider",
        "openai",
        "--api-key",
        KEY,
        "--base-url",
        &format!("{}/custom/v1", server.uri()),
        "--model",
        MODEL,
    ]))
    .await;
    let credentials = std::fs::read(data.join("credentials.json")).unwrap();
    let key_file = data.join(".bamboo_encryption_key");
    std::fs::write(&key_file, hex::encode(ENCRYPTION_KEY)).unwrap();
    // Personal storage is deliberately unusable. Even opening it for a
    // startup recovery pass would fail or alter a sentinel.
    let sentinels = [
        "sessions",
        "sessions.json",
        "sessions-index.sqlite3",
        "session_search.db",
        "metrics.db",
    ];
    for path in sentinels {
        std::fs::write(data.join(path), b"private").unwrap();
    }
    for (explicit_home, turns) in [
        (false, &["first isolated turn", "follow-up turn"][..]),
        (true, &["new connection"][..]),
    ] {
        let mut command = bamboo(&home);
        command
            .env("HOME", &scratch)
            .env("USERPROFILE", &scratch)
            .env("TMPDIR", &scratch)
            .env("TEMP", &scratch)
            .env("TMP", &scratch)
            .args(["acp", "--isolated"]);
        if explicit_home {
            command
                .env("BAMBOO_DATA_DIR", home.join("wrong-home"))
                .arg("--data-dir")
                .arg(&data);
        } else {
            // A scheduler can keep only BAMBOO_DATA_DIR and supply a fresh
            // HOME. The existing credential key must still work in place.
            command.env_remove("BAMBOO_CONFIG_ENCRYPTION_KEY");
        }
        let (mut process, mut client) = connect(&mut command).await;
        assert!(client.capabilities["sessionCapabilities"]
            .get("resume")
            .is_none());
        let session = client
            .request(
                2,
                "session/new",
                json!({"cwd": workspace, "mcpServers": []}),
            )
            .await;
        for (index, text) in turns.iter().enumerate() {
            let id = json!(index + 3);
            client.prompt(id.clone(), &session["sessionId"], text).await;
            let (reply, _) = client.response(id).await;
            assert_eq!(reply["stopReason"], "end_turn");
        }
        let runtime = std::fs::read_dir(&scratch)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|dir| dir.join("sessions-index.sqlite3").is_file())
            .expect("runtime must have its own index");
        assert!(runtime.join("session_search.db").is_file());
        assert!(std::fs::read_dir(runtime.join("sessions"))
            .unwrap()
            .next()
            .is_some());
        assert!(!runtime.join("credentials.json").exists());
        assert!(!runtime.join(".bamboo_encryption_key").exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(runtime.metadata().unwrap().permissions().mode() & 0o077, 0);
        }
        drop(client.input);
        assert!(process.wait().await.unwrap().success());
        assert!(!runtime.exists());
    }
    let requests = server.received_requests().await.unwrap();
    let bodies: Vec<_> = requests
        .iter()
        .filter(|request| request.method == "POST")
        .map(|request| String::from_utf8_lossy(&request.body))
        .collect();
    assert!(bodies[1].contains("first isolated turn"));
    assert!(!bodies[2].contains("first isolated turn"));
    assert_eq!(
        std::fs::read(data.join("credentials.json")).unwrap(),
        credentials
    );
    for path in sentinels {
        assert_eq!(std::fs::read(data.join(path)).unwrap(), b"private");
    }
    assert!(!data.join("events").exists());
    assert!(!data.join("schedules").exists());
    assert!(!home.join("jiandu").exists());
    assert!(!home.join("wrong-home").exists());
    assert_eq!(
        std::fs::read_to_string(key_file).unwrap(),
        hex::encode(ENCRYPTION_KEY)
    );
}
