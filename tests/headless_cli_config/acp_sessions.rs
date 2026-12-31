use super::*;
use bamboo_infrastructure::test_support::within_secs;
use std::collections::BTreeSet;

impl Client {
    async fn new_handle(&mut self, cwd: &Path) -> Value {
        self.request(2, "session/new", json!({"cwd":cwd, "mcpServers":[]}))
            .await["sessionId"]
            .clone()
    }

    async fn error(&mut self, method: &str, params: Value) -> Value {
        self.send(json!({"id":90,"method":method,"params":params}))
            .await;
        let (frame, updates) = self.response_frame(json!(90)).await;
        assert!(updates.is_empty());
        assert!(frame.get("result").is_none(), "{frame}");
        frame["error"].clone()
    }

    async fn close(&mut self, id: &Value) {
        assert_eq!(
            self.request(91, "session/close", json!({"sessionId":id}))
                .await,
            json!({})
        );
    }

    async fn unavailable(&mut self, id: &Value) {
        for (method, params) in [
            (
                "session/prompt",
                json!({"sessionId":id, "prompt":[{"type":"text","text":"private prompt"}]}),
            ),
            (
                "session/set_config_option",
                json!({"sessionId":id,"configId":"model","value":MODEL}),
            ),
        ] {
            let error = self.error(method, params).await;
            assert_eq!(error["code"], -32002, "{error}");
            assert_eq!(error["data"], json!({"sessionId":id}));
        }
    }
}

#[tokio::test]
async fn unavailable_acp_handles_have_a_distinct_error_and_no_side_effects() {
    within_secs(90, async {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().canonicalize().unwrap();
        let server = MockServer::start().await;
        let (mut first, mut old) = start_client(&home, &server, &home.join("previous")).await;
        let previous = old.new_handle(&home).await;
        drop(old.input);
        assert!(first.wait().await.unwrap().success());

        let artifacts = home.join("current");
        let (mut process, mut client) = start_client(&home, &server, &artifacts).await;
        let live = client.new_handle(&home).await;
        let unknown = json!("synthetic-unissued-handle");
        client.unavailable(&unknown).await;
        client.unavailable(&previous).await;
        let bad = client
            .error(
                "session/set_config_option",
                json!({"sessionId":live,"configId":"model","value":"unsupported"}),
            )
            .await;
        assert_eq!(bad["code"], -32602);
        assert_eq!(
            client
                .error("session/prompt", json!({"sessionId":live,"prompt":[]}))
                .await["code"],
            -32602
        );
        assert_eq!(
            client
                .error("session/prompt", json!({"sessionId":42,"prompt":[]}))
                .await["code"],
            -32602
        );
        assert_eq!(
            client
                .error(
                    "session/load",
                    json!({"sessionId":previous,"cwd":home,"mcpServers":[]})
                )
                .await["code"],
            -32601
        );
        let list = client.request(5, "session/list", json!({})).await;
        assert_eq!(list["sessions"], json!([{"sessionId":live,"cwd":home}]));
        drop(client.input);
        assert!(process.wait().await.unwrap().success());
        assert!(server.received_requests().await.unwrap().is_empty());
        for entry in std::fs::read_dir(&artifacts).unwrap() {
            let file = entry.unwrap().path();
            assert_eq!(file.extension().unwrap(), "jsonl");
            let trace = std::fs::read_to_string(file).unwrap();
            for denied in [
                unknown.as_str().unwrap(),
                previous.as_str().unwrap(),
                "private prompt",
                "prompt_execution",
            ] {
                assert!(!trace.contains(denied));
            }
        }
    })
    .await
}

#[tokio::test]
async fn acp_lists_only_live_connection_handles_and_closes_idempotently() {
    within_secs(90, async {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().canonicalize().unwrap();
        let other = home.join("other");
        std::fs::create_dir(&other).unwrap();
        let server = MockServer::start().await;
        let (mut process, mut client) = start_client(&home, &server, &home.join("artifacts")).await;
        let capabilities = &client.capabilities["sessionCapabilities"];
        assert_eq!(capabilities["list"], json!({}));
        assert_eq!(capabilities["close"], json!({}));
        assert!(capabilities.get("resume").is_none());
        let single = client.new_handle(&other).await;
        let mut expected = BTreeSet::new();
        for _ in 0..35 {
            expected.insert(client.new_handle(&home).await.as_str().unwrap().to_owned());
        }
        let mut params = json!({"cwd":home});
        let mut found = BTreeSet::new();
        let mut pages = 0;
        loop {
            let page = client.request(4, "session/list", params.clone()).await;
            let items = page["sessions"].as_array().unwrap();
            assert!(!items.is_empty() && items.len() <= 32);
            for item in items {
                assert_eq!(item.as_object().unwrap().len(), 2);
                assert_eq!(item["cwd"], json!(home));
                assert!(found.insert(item["sessionId"].as_str().unwrap().to_owned()));
            }
            pages += 1;
            let Some(cursor) = page.get("nextCursor") else {
                break;
            };
            params["cursor"] = cursor.clone();
        }
        assert!(pages > 1);
        assert_eq!(expected, found);
        assert_eq!(
            client
                .error("session/list", json!({"cursor":"invalid"}))
                .await["code"],
            -32602
        );
        assert_eq!(
            client
                .error("session/list", json!({"cwd":"relative"}))
                .await["code"],
            -32602
        );
        client.close(&json!("unknown")).await;
        client.close(&single).await;
        client.close(&single).await;
        client.unavailable(&single).await;
        assert_eq!(
            client
                .request(6, "session/list", json!({"cwd":other}))
                .await["sessions"],
            json!([])
        );
        drop(client.input);
        assert!(process.wait().await.unwrap().success());
        assert!(server.received_requests().await.unwrap().is_empty());
    })
    .await
}

fn parallel_response(body: &str, file: &Path) -> actix_web::HttpResponse {
    use futures::StreamExt;
    let mut response = actix_web::HttpResponse::Ok();
    response.content_type("text/event-stream");
    let text = |text: &str| {
        anthropic_counted_body(
            12,
            1,
            if body.contains("resume-A") {
                "max_tokens"
            } else {
                "end_turn"
            },
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":text}),
        )
    };
    if body.contains("hold-A") {
        let partial = text("stream-A")
            .split_once("event: content_block_stop")
            .unwrap()
            .0
            .to_owned();
        let chunk = Ok::<_, std::io::Error>(actix_web::web::Bytes::from(partial));
        return response
            .streaming(futures::stream::iter([chunk]).chain(futures::stream::pending()));
    }
    if !body.contains("toolu_parallel") && !body.contains("again-B") {
        return response.body(anthropic_counted_body(
            20,
            2,
            "tool_use",
            json!({"type":"tool_use","id":"toolu_parallel","name":"Read","input":{}}),
            json!({"type":"input_json_delta","partial_json":json!({"file_path":file}).to_string()}),
        ));
    }
    response.body(text(if body.contains("resume-A") {
        "done-A"
    } else {
        "done-B"
    }))
}

// Keep the first SSE response open after a visible delta. Run a tool and
// finish a second conversation before closing the first one.
#[tokio::test]
async fn acp_close_drains_only_its_stream_and_preserves_other_history() {
    use actix_web::{web, App, HttpResponse, HttpServer};

    within_secs(90, async {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().canonicalize().unwrap();
        let a = home.join("a");
        let b = home.join("b");
        std::fs::create_dir_all(a.join("nested")).unwrap();
        std::fs::create_dir(&b).unwrap();
        std::fs::write(a.join("fixture.txt"), "only A can see this").unwrap();
        std::fs::write(b.join("fixture.txt"), "only B can see this").unwrap();
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let gate = release.clone();
        let base = home.clone();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/v1/", listener.local_addr().unwrap());
        let (send, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let server = HttpServer::new(move || {
            let send = send.clone();
            let gate = gate.clone();
            let base = base.clone();
            let models = web::get().to(|| async {
                HttpResponse::Ok()
                    .json(json!({"data":[{"id":MODEL,"max_tokens":MESSAGES_OUTPUT_LIMIT}]}))
            });
            let messages = web::post().to(move |body: String| {
                let _ = send.send(body.clone());
                let resume = body.contains("resume-A");
                let file = base
                    .join(if resume { "a" } else { "b" })
                    .join("fixture.txt");
                let gate = gate.clone();
                async move {
                    if resume && !body.contains("toolu_parallel") {
                        gate.notified().await;
                    }
                    parallel_response(&body, &file)
                }
            });
            App::new()
                .route("/v1/models", models)
                .route("/v1/messages", messages)
        })
        .workers(1)
        .disable_signals()
        .listen(listener)
        .unwrap()
        .run();
        let stop = server.handle();
        let task = tokio::spawn(server);
        let mut command = bamboo(&home);
        gateway_environment(&mut command, "anthropic", &endpoint);
        let (mut process, mut client) =
            connect(command.args(["acp", "--provider", "anthropic", "--model", MODEL])).await;
        let first = client.new_handle(&a).await;
        let second = client.new_handle(&b).await;
        let nested = client.new_handle(&a.join("nested")).await;
        client.prompt(json!(10), &first, "hold-A").await;
        let line = client.output.next_line().await.unwrap().unwrap();
        let update: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(update["params"]["sessionId"], first);
        assert_eq!(update["params"]["update"]["content"]["text"], "stream-A");
        assert!(requests.recv().await.unwrap().contains("hold-A"));

        for handle in [&first, &nested] {
            client.prompt(json!(11), handle, "conflict").await;
            assert_eq!(
                client.response_frame(json!(11)).await.0["error"]["code"],
                -32602
            );
        }
        client.prompt(json!(12), &second, "read-B").await;
        let (reply, updates) = client.response(json!(12)).await;
        assert_eq!(reply["usage"]["totalTokens"], 35);
        assert!(updates.iter().all(|u| u["sessionId"] == second));
        assert!(updates
            .iter()
            .any(|u| u["update"]["sessionUpdate"] == "tool_call_update"
                && u["update"]["status"] == "completed"));
        assert!(updates
            .iter()
            .any(|u| u["update"]["content"]["text"] == "done-B"));
        for n in 0..2 {
            let body = requests.recv().await.unwrap();
            assert!(!body.contains("hold-A"));
            assert!(body.contains("read-B"));
            if n == 1 {
                assert!(body.contains("only B can see this"));
            }
        }

        for id in [13, 14] {
            client
                .send(json!({"id":id,"method":"session/close","params":{"sessionId":first}}))
                .await;
        }
        assert_eq!(
            client.response(json!(10)).await.0["stopReason"],
            "cancelled"
        );
        for id in [13, 14] {
            let (reply, updates) = client.response(json!(id)).await;
            assert_eq!(reply, json!({}));
            assert!(updates.is_empty());
        }
        client.unavailable(&first).await;
        // B starts and completes between A's admission and its tool round.
        // A must still own its runner and the final model stop reason.
        let resumed = client.new_handle(&a).await;
        client.prompt(json!(16), &resumed, "resume-A").await;
        assert!(requests.recv().await.unwrap().contains("resume-A"));
        client.prompt(json!(15), &second, "again-B").await;
        let (reply, updates) = client.response(json!(15)).await;
        assert_eq!(reply["usage"]["totalTokens"], 48);
        assert!(updates.iter().all(|u| u["sessionId"] == second));
        let body = requests.recv().await.unwrap();
        assert!(body.contains("again-B") && body.contains("read-B"));
        assert!(!body.contains("hold-A"));
        release.notify_one();
        let (reply, updates) = client.response(json!(16)).await;
        assert_eq!(reply["stopReason"], "max_tokens");
        assert_eq!(reply["usage"]["totalTokens"], 35);
        assert!(updates.iter().all(|u| u["sessionId"] == resumed));
        let body = requests.recv().await.unwrap();
        assert!(body.contains("only A can see this"));
        assert!(!body.contains("again-B") && !body.contains("hold-A"));
        client.close(&second).await;
        drop(client.input);
        assert!(process.wait().await.unwrap().success());
        assert!(client.output.next_line().await.unwrap().is_none());
        assert!(requests.try_recv().is_err());
        stop.stop(false).await;
        task.await.unwrap().unwrap();
    })
    .await
}

#[tokio::test]
async fn acp_bounds_parallel_work_targets_cancellation_and_drains_on_eof() {
    within_secs(90, async {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().canonicalize().unwrap();
        let artifacts = home.join("artifacts");
        let server = MockServer::start().await;
        mount_anthropic_catalog(&server, "/v1").await;
        let (started, mut requests) = tokio::sync::mpsc::unbounded_channel();
        Mock::given(path("/v1/messages"))
            .respond_with(move |_: &wiremock::Request| {
                let _ = started.send(());
                anthropic_stream().set_delay(Duration::from_secs(120))
            })
            .expect(4)
            .mount(&server)
            .await;
        let (mut process, mut client) = start_client(&home, &server, &artifacts).await;
        let mut handles = Vec::new();
        for name in ["a", "b", "c"] {
            let cwd = home.join(name);
            std::fs::create_dir(&cwd).unwrap();
            handles.push(client.new_handle(&cwd).await);
        }
        let [a, b, c] = &handles[..] else {
            unreachable!()
        };
        for (id, handle) in [(json!("a"), a), (json!(20), b)] {
            client.prompt(id, handle, "hold").await;
            requests.recv().await.unwrap();
        }
        client.prompt(json!(21), c, "over limit").await;
        assert_eq!(
            client.response_frame(json!(21)).await.0["error"]["code"],
            -32602
        );
        client
            .send(json!({"method":"$/cancel_request","params":{"requestId":"a"}}))
            .await;
        assert_eq!(
            client.response(json!("a")).await.0["stopReason"],
            "cancelled"
        );
        // An unrelated close and a late cancellation cannot disturb the survivor.
        client.close(&json!("foreign")).await;
        client
            .send(json!({"method":"$/cancel_request","params":{"requestId":"a"}}))
            .await;
        client.prompt(json!(22), c, "third").await;
        requests.recv().await.unwrap();
        client
            .send(json!({"method":"session/cancel","params":{"sessionId":b}}))
            .await;
        assert_eq!(
            client.response(json!(20)).await.0["stopReason"],
            "cancelled"
        );
        client.prompt(json!(23), a, "another").await;
        requests.recv().await.unwrap();
        drop(client.input);
        assert!(process.wait().await.unwrap().success());
        let trace = std::fs::read_dir(artifacts)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|file| file.extension().is_some_and(|ext| ext == "jsonl"))
            .unwrap();
        let mut cancelled = std::fs::read_to_string(trace)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|row| row["stage"] == "prompt_execution" && row["outcome"] == "cancelled")
            .map(|row| row["session_id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        cancelled.sort();
        let mut expected = [a, a, b, c].map(|handle| handle.as_str().unwrap().to_owned());
        expected.sort();
        assert_eq!(cancelled, expected);
    })
    .await
}
