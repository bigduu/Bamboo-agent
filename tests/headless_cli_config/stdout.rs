use super::*;
use actix_web::{web, App, HttpResponse, HttpServer};
use futures::StreamExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Disconnect {
    FirstFrame,
    ToolStarted,
    FinalJson,
    FinalJsonAfterRead,
    Text,
}

#[tokio::test]
async fn closed_stdout_stops_text_output_without_retrying() {
    disconnected(Disconnect::Text).await;
}

#[tokio::test]
async fn closed_stdout_prevents_stream_admission() {
    disconnected(Disconnect::FirstFrame).await;
}

#[tokio::test]
async fn closed_stdout_stops_the_stream_after_a_tool_starts() {
    disconnected(Disconnect::ToolStarted).await;
}

#[tokio::test]
async fn closed_stdout_preserves_the_finished_json_report() {
    disconnected(Disconnect::FinalJson).await;
}

#[tokio::test]
async fn closed_stdout_does_not_replay_a_completed_read() {
    disconnected(Disconnect::FinalJsonAfterRead).await;
}

struct Provider {
    calls: AtomicUsize,
    file: Option<std::path::PathBuf>,
    hold_answer: bool,
    reader_closed: Notify,
}

async fn messages(provider: web::Data<Provider>) -> HttpResponse {
    let call = provider.calls.fetch_add(1, Ordering::SeqCst);
    let mut response = HttpResponse::Ok();
    response.content_type("text/event-stream");
    if let Some(file) = provider.file.as_ref().filter(|_| call == 0) {
        return response.body(anthropic_counted_body(
            12,
            4,
            "tool_use",
            json!({"type":"tool_use","id":"one-read","name":"Read","input":{}}),
            json!({"type":"input_json_delta","partial_json":json!({"file_path":file}).to_string()}),
        ));
    }
    let reply = anthropic_counted_body(
        12,
        1,
        "end_turn",
        json!({"type":"text","text":""}),
        json!({"type":"text_delta","text":ANSWER}),
    );
    if provider.hold_answer {
        // A fast Read may have already completed before the parent sees ToolStart.
        // Keep the following round active until writing its first token fails.
        provider.reader_closed.notified().await;
        let (prefix, _) = reply.split_once("event: message_delta").unwrap();
        let chunk = Ok::<_, std::io::Error>(web::Bytes::copy_from_slice(prefix.as_bytes()));
        return response
            .streaming(futures::stream::iter([chunk]).chain(futures::stream::pending()));
    }
    response.body(reply)
}

async fn disconnected(when: Disconnect) {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().canonicalize().unwrap();
    let artifacts = workspace.join("reports");
    let read = matches!(
        when,
        Disconnect::ToolStarted | Disconnect::FinalJsonAfterRead
    );
    let provider = web::Data::new(Provider {
        calls: AtomicUsize::new(0),
        file: read.then(|| {
            let file = workspace.join("guide.txt");
            std::fs::write(&file, "Read once").unwrap();
            file
        }),
        hold_answer: when == Disconnect::ToolStarted,
        reader_closed: Notify::new(),
    });
    let shared = provider.clone();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(shared.clone())
            .route("/v1/messages", web::post().to(messages))
            .route(
                "/v1/models",
                web::get().to(|| async {
                    web::Json(json!({"data":[{"id":MODEL, "max_tokens":MESSAGES_OUTPUT_LIMIT}]}))
                }),
            )
    })
    .workers(1)
    .disable_signals()
    .bind(("127.0.0.1", 0))
    .unwrap();
    let endpoint = format!("http://{}/v1/", server.addrs()[0]);
    let server = server.run();
    let handle = server.handle();
    let task = tokio::spawn(server);

    let mut command = bamboo(&workspace);
    gateway_environment(&mut command, "anthropic", &endpoint);
    command
        .args([
            "-p",
            if read { "Read guide.txt once" } else { "ping" },
            "--provider",
            "anthropic",
            "--model",
            MODEL,
            "--timeout",
            "20",
            "--artifacts-dir",
        ])
        .arg(&artifacts)
        .stderr(Stdio::piped());
    match when {
        Disconnect::FirstFrame | Disconnect::ToolStarted => {
            command.arg("--stream-json");
        }
        Disconnect::FinalJson | Disconnect::FinalJsonAfterRead => {
            command.arg("--json");
        }
        Disconnect::Text => {}
    }
    if when == Disconnect::ToolStarted {
        command.stdout(Stdio::piped());
    } else {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        command.stdout(Stdio::from(writer));
    }
    let mut child = command.spawn().unwrap();
    drop(command);
    let output = tokio::time::timeout(Duration::from_secs(35), async {
        if when == Disconnect::ToolStarted {
            let mut events = BufReader::new(child.stdout.take().unwrap()).lines();
            loop {
                let line = events.next_line().await.unwrap().expect("tool start");
                let event: Value = serde_json::from_str(&line).unwrap();
                if event["type"] == "tool_start" {
                    break;
                }
            }
            drop(events);
            provider.reader_closed.notify_one();
        }
        child.wait_with_output().await.unwrap()
    })
    .await
    .expect("closed stdout must not strand the CLI");

    let report: Value =
        serde_json::from_slice(&std::fs::read(artifacts.join("run.json")).unwrap()).unwrap();
    let status = report["status"].as_str().unwrap();
    handle.stop(false).await;
    task.await.unwrap().unwrap();
    let requests = provider.calls.load(Ordering::SeqCst);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(1),
        "{when:?} report={status} requests={requests}"
    );
    assert!(!stderr.contains("panicked"));
    assert_eq!(stderr.matches("stdout delivery failed").count(), 1);
    match when {
        Disconnect::FirstFrame => {
            assert_eq!(requests, 0);
            assert!(report["run_id"].is_null());
            assert_eq!(status, "error");
        }
        Disconnect::ToolStarted => {
            assert!((1..=2).contains(&requests));
            assert_eq!(status, "cancelled");
        }
        Disconnect::Text => {
            assert_eq!(requests, 1);
            // The runner can retire before its single token is printed.
            assert!(matches!(status, "cancelled" | "finished"));
        }
        Disconnect::FinalJson | Disconnect::FinalJsonAfterRead => {
            assert_eq!(requests, if read { 2 } else { 1 });
            assert_eq!(status, "finished");
        }
    }
    if read {
        let trajectory: Value =
            serde_json::from_slice(&std::fs::read(artifacts.join("trajectory.json")).unwrap())
                .unwrap();
        assert_eq!(trajectory["extra"]["status"], status);
        let calls = trajectory["steps"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|step| step["tool_calls"].as_array())
            .flatten()
            .count();
        assert_eq!(calls, 1);
    }
}
