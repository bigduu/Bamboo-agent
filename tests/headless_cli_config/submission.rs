use super::*;

fn prompt(dir: &Path, server: &MockServer, text: &str) -> Command {
    let mut cmd = bamboo(dir);
    gateway_environment(&mut cmd, "anthropic", &format!("{}/v1/", server.uri()));
    cmd.args([
        "-p",
        text,
        "--model",
        "anthropic:fixture-model",
        "--timeout",
        "20",
        "--json",
    ]);
    cmd
}

async fn provider() -> MockServer {
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/v1").await;
    server
}

async fn calls(server: &MockServer) -> Vec<wiremock::Request> {
    server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.url.path() == "/v1/messages")
        .collect()
}

async fn reply(server: &MockServer, response: ResponseTemplate) {
    Mock::given(path("/v1/messages"))
        .and(method("POST"))
        .respond_with(response)
        .up_to_n_times(1)
        .mount(server)
        .await;
}

#[tokio::test]
async fn unkeyed_repeats_remain_distinct() {
    let dir = tempfile::tempdir().unwrap();
    let server = provider().await;
    for _ in 0..3 {
        reply(&server, anthropic_stream()).await;
    }
    let launch = || prompt(dir.path(), &server, "repeat");
    let first = single_json_result(&run(&mut launch()).await);
    let resume = || {
        let mut cmd = launch();
        cmd.args(["-s", first["session_id"].as_str().unwrap()]);
        cmd
    };
    let one = single_json_result(&run(&mut resume()).await);
    let two = single_json_result(&run(&mut resume()).await);
    assert_eq!(one["session_id"], two["session_id"]);
    assert!(one["run_id"].is_string());
    assert_ne!(one["run_id"], two["run_id"]);
    assert_eq!(calls(&server).await.len(), 3);
}

#[tokio::test]
async fn concurrent_request_id_starts_one_session_and_recovers_its_terminal_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let server = provider().await;
    reply(
        &server,
        anthropic_stream().set_delay(Duration::from_millis(650)),
    )
    .await;
    let launch = || {
        let mut cmd = prompt(dir.path(), &server, "run once");
        cmd.args(["--request-id", "one-job"]);
        cmd
    };
    let (mut a, mut b) = (launch(), launch());
    let (a, b) = tokio::join!(run_to_exit(&mut a), run_to_exit(&mut b));
    let (winner, other) = if a.status.success() { (a, b) } else { (b, a) };
    assert!(
        winner.status.success(),
        "{}",
        String::from_utf8_lossy(&winner.stderr)
    );
    let result = single_json_result(&winner);
    assert_eq!(result["result"], ANSWER);
    assert!(result["session_id"].is_string() && result["run_id"].is_string());
    if other.status.success() {
        assert_eq!(single_json_result(&other), result);
    } else {
        assert!(single_json_result(&other)["error"]
            .as_str()
            .unwrap()
            .contains("unknown"));
    }
    assert_eq!(single_json_result(&run(&mut launch()).await), result);
    for mut changed in [
        {
            let mut cmd = prompt(dir.path(), &server, "changed prompt");
            cmd.args(["--request-id", "one-job"]);
            cmd
        },
        {
            let mut cmd = launch();
            cmd.args(["--skill-mode", "ask"]);
            cmd
        },
        {
            let mut cmd = launch();
            cmd.arg("--workspace").arg(dir.path().join("bamboo"));
            cmd
        },
        {
            let mut cmd = launch();
            cmd.args(["-s", result["session_id"].as_str().unwrap()]);
            cmd
        },
    ] {
        let out = run_to_exit(&mut changed).await;
        assert!(!out.status.success());
        assert!(single_json_result(&out)["error"]
            .as_str()
            .unwrap()
            .contains("conflict"));
        for bytes in [&out.stdout, &out.stderr] {
            let message = String::from_utf8_lossy(bytes);
            assert!(!message.contains("changed prompt") && !message.contains("one-job"));
        }
    }
    assert_eq!(calls(&server).await.len(), 1);
}

#[tokio::test]
async fn lost_stdout_after_resumed_read_replays_without_a_second_tool_call() {
    let dir = tempfile::tempdir().unwrap();
    let server = provider().await;
    let file = dir.path().join("fixture.txt");
    let marker = uuid::Uuid::new_v4().to_string();
    std::fs::write(&file, &marker).unwrap();
    reply(&server, anthropic_stream()).await;
    reply(
        &server,
        anthropic_counted_stream(
            12,
            4,
            "tool_use",
            json!({"type":"tool_use","id":"one-read","name":"Read","input":{}}),
            json!({"type":"input_json_delta","partial_json":json!({"file_path":file}).to_string()}),
        ),
    )
    .await;
    reply(
        &server,
        anthropic_counted_stream(
            12,
            2,
            "end_turn",
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":marker}),
        ),
    )
    .await;
    let first = single_json_result(&run(&mut prompt(dir.path(), &server, "init")).await);
    let id = first["session_id"].as_str().unwrap();
    let launch = || {
        let mut cmd = prompt(dir.path(), &server, "read fixture.txt");
        cmd.args(["-s", id, "--request-id", "read-job"]);
        cmd
    };
    let artifacts = dir.path().join("attempt-1");
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let mut broken = launch();
    broken
        .arg("--artifacts-dir")
        .arg(&artifacts)
        .stdout(Stdio::from(writer))
        .stderr(Stdio::piped());
    let status = broken.spawn().unwrap().wait_with_output().await.unwrap();
    assert_eq!(
        status.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    let report: Value =
        serde_json::from_slice(&std::fs::read(artifacts.join("run.json")).unwrap()).unwrap();
    assert_eq!(report["status"], "finished");
    let recovered = single_json_result(&run(launch().arg("--artifacts-dir").arg(&artifacts)).await);
    assert_eq!(recovered["session_id"], id);
    assert_eq!(recovered["run_id"], report["run_id"]);
    assert_eq!(recovered["result"], marker);
    assert_eq!(recovered["tool_call_count"], 1);
    assert_eq!(recovered, single_json_result(&run(&mut launch()).await));
    let requests = calls(&server).await;
    assert_eq!(requests.len(), 3);
    assert!(String::from_utf8_lossy(&requests[2].body).contains(&marker));
}

#[tokio::test]
async fn expired_result_never_admits_another_turn() {
    let dir = tempfile::tempdir().unwrap();
    let server = provider().await;
    reply(&server, anthropic_stream()).await;
    let launch = || {
        let mut cmd = prompt(dir.path(), &server, "one-time input");
        cmd.args(["--request-id", "expire-this-job"]);
        cmd
    };
    run(&mut launch()).await;
    let db =
        rusqlite::Connection::open(dir.path().join("bamboo/headless-submissions.sqlite3")).unwrap();
    let (key, intent, remaining): (String, String, i64) = db
        .query_row(
            "SELECT id,intent,expires-unixepoch() FROM submissions",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(key.len(), 64);
    assert_eq!(intent.len(), 64);
    assert!((6 * 86400..=7 * 86400).contains(&remaining));
    db.execute("UPDATE submissions SET expires=unixepoch()-1", [])
        .unwrap();
    let expired = run_to_exit(&mut launch()).await;
    assert!(!expired.status.success());
    assert!(single_json_result(&expired)["error"]
        .as_str()
        .unwrap()
        .contains("expired"));
    let counts: (i64, i64) = db
        .query_row(
            "SELECT count(*),count(result) FROM submissions",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (1, 0));
    assert_eq!(calls(&server).await.len(), 1);
}

#[tokio::test]
async fn owner_exit_with_an_inflight_prompt_leaves_the_request_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let server = provider().await;
    reply(
        &server,
        anthropic_stream().set_delay(Duration::from_secs(30)),
    )
    .await;
    let launch = || {
        let mut cmd = prompt(dir.path(), &server, "do not resubmit");
        cmd.args(["--request-id", "interrupted-job"]);
        cmd
    };
    let mut child = launch()
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(25), async {
        while calls(&server).await.is_empty() {
            assert!(child.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    child.kill().await.unwrap();
    let retry = run_to_exit(&mut launch()).await;
    assert!(!retry.status.success());
    assert!(single_json_result(&retry)["error"]
        .as_str()
        .unwrap()
        .contains("unknown"));
    assert_eq!(calls(&server).await.len(), 1);
}

#[tokio::test]
async fn changing_output_format_replays_only_the_terminal_answer() {
    let dir = tempfile::tempdir().unwrap();
    let server = provider().await;
    reply(&server, anthropic_stream()).await;
    let launch = || {
        let mut cmd = bamboo(dir.path());
        gateway_environment(&mut cmd, "anthropic", &format!("{}/v1/", server.uri()));
        cmd.args([
            "-p",
            "format test",
            "--provider",
            "anthropic",
            "--request-id",
            "format-job",
        ]);
        cmd
    };
    let first = ndjson_events(&run(launch().arg("--stream-json")).await);
    assert!(first.len() > 1);
    let replay = ndjson_events(&run(launch().arg("--stream-json")).await);
    assert_eq!(replay.as_slice(), &first[first.len() - 1..]);
    let text = run(&mut launch()).await;
    assert_eq!(String::from_utf8(text.stdout).unwrap().trim(), ANSWER);
    assert_eq!(calls(&server).await.len(), 1);
}
