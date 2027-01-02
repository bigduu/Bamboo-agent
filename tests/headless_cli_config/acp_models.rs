//! Keep ACP choices session-local, including while a previous request is in flight.
use super::*;
use actix_web::{web, App, HttpResponse, HttpServer};
use bamboo_infrastructure::test_support::within_secs;
use std::{fs, sync::Arc};
use tokio::sync::Notify;

const OTHER: &str = "fixture-other";

fn option(sid: &Value, model: &str) -> Value {
    json!({"sessionId":sid,"configId":"model","value":model})
}

async fn reject(client: &mut Client, sid: &Value, model: &str) {
    client
        .send(json!({"id":42,"method":"session/set_config_option","params":option(sid,model)}))
        .await;
    let (response, updates) = client.response_frame(json!(42)).await;
    assert!(updates.is_empty());
    assert_eq!(response["error"]["code"], -32602, "{response}");
}

#[actix_web::test]
async fn acp_switches_only_future_turns_on_the_selected_handle() {
    within_secs(120, exercise()).await;
}

async fn exercise() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().canonicalize().unwrap();
    let data = home.join("bamboo");
    let workspace = home.join("project");
    fs::create_dir(&data).unwrap();
    fs::create_dir(&workspace).unwrap();
    let job = super::resume::private_dir(&home);
    let gate = Arc::new(Notify::new());
    let release = gate.clone();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let (send, mut calls) = tokio::sync::mpsc::unbounded_channel();
    let server = HttpServer::new(move || {
        let send = send.clone();
        let gate = gate.clone();
        let messages = web::post().to(move |body: web::Json<Value>| {
            let hold = body["messages"].to_string().contains("hold amber-101")
                && !body["messages"].to_string().contains("continue amber-911");
            let _ = send.send(body.into_inner());
            let gate = gate.clone();
            async move {
                if hold {
                    gate.notified().await;
                }
                HttpResponse::Ok()
                    .content_type("text/event-stream")
                    .body(anthropic_counted_body(
                        12,
                        1,
                        "end_turn",
                        json!({"type":"text","text":""}),
                        json!({"type":"text_delta","text":"answer 204"}),
                    ))
            }
        });
        let models = web::get().to(|| async {
            HttpResponse::Ok()
                .json(json!({"data":[{"id":MODEL},{"id":OTHER},{"id":"discovery-only"}]}))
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
    tokio::spawn(server);

    fs::write(
        data.join("config.json"),
        json!({
            "default_provider_instance":"fixture",
            "provider_instances":{"fixture":{
                "provider_type":"anthropic","api_key":KEY,"base_url":endpoint,"model":MODEL,
                "runtime_models":[MODEL,OTHER,"vision-only"],
                "model_capabilities":{"vision-only":{"supports_vision":true}}
            }}
        })
        .to_string(),
    )
    .unwrap();
    let launch = || {
        let mut command = bamboo(&home);
        command
            .args(["acp", "--provider", "fixture", "--session-dir"])
            .arg(job.path());
        command
    };
    let create = json!({"cwd":workspace,"mcpServers":[]});
    let (mut process, mut client) = connect(&mut launch()).await;
    let a = client.request(2, "session/new", create.clone()).await;
    let sid = &a["sessionId"];
    let picker = &a["configOptions"][0];
    assert_eq!(picker["currentValue"], MODEL);
    assert_eq!(
        picker["options"],
        json!([
            {"value":MODEL,"name":format!("fixture/{MODEL}")},
            {"value":OTHER,"name":format!("fixture/{OTHER}")}
        ])
    );
    assert!(!a.to_string().contains(KEY));

    client.prompt(json!(3), sid, "hold amber-101").await;
    let first = calls.recv().await.unwrap();
    assert_eq!(first["model"], MODEL);
    let selection = client
        .request(4, "session/set_config_option", option(sid, OTHER))
        .await;
    assert_eq!(selection["configOptions"][0]["currentValue"], OTHER);
    release.notify_one();
    assert_eq!(client.response(json!(3)).await.0["stopReason"], "end_turn");
    for bad in [
        "discovery-only",
        "vision-only",
        "foreign/fixture-model",
        "unlisted",
    ] {
        reject(&mut client, sid, bad).await;
    }

    let b = client.request(5, "session/new", create.clone()).await;
    assert_eq!(b["configOptions"], a["configOptions"]);
    client.prompt(json!(6), &b["sessionId"], "bravo-532").await;
    assert_eq!(client.response(json!(6)).await.0["stopReason"], "end_turn");
    let other_session = calls.recv().await.unwrap();
    assert_eq!(other_session["model"], MODEL);
    assert!(!other_session["messages"].to_string().contains("amber-101"));
    client.prompt(json!(7), sid, "continue amber-911").await;
    assert_eq!(client.response(json!(7)).await.0["stopReason"], "end_turn");
    let switched = calls.recv().await.unwrap();
    assert_eq!(switched["model"], OTHER);
    let messages = switched["messages"].to_string();
    for needle in ["hold amber-101", "answer 204", "continue amber-911"] {
        assert_eq!(messages.matches(needle).count(), 1);
    }
    assert!(!messages.contains("bravo-532"));
    drop(client.input);
    assert!(process.wait().await.unwrap().success());

    // A restart pinned to the default cannot restore the switched history.
    let resume = json!({"sessionId":sid,"cwd":workspace,"mcpServers":[]});
    let (mut process, mut client) = connect(launch().args(["--model", MODEL])).await;
    let pinned = client.request(2, "session/new", create).await;
    assert_eq!(
        pinned["configOptions"][0]["options"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    reject(&mut client, &pinned["sessionId"], OTHER).await;
    let selected = client
        .request(
            3,
            "session/set_config_option",
            option(&pinned["sessionId"], &format!("fixture/{MODEL}")),
        )
        .await;
    assert_eq!(selected["configOptions"], pinned["configOptions"]);
    client
        .send(json!({"id":4,"method":"session/resume","params":resume}))
        .await;
    assert_eq!(
        client.response_frame(json!(4)).await.0["error"]["code"],
        -32002
    );
    drop(client.input);
    assert!(process.wait().await.unwrap().success());

    let (mut process, mut client) = connect(&mut launch()).await;
    let restored = client.request(2, "session/resume", resume).await;
    assert_eq!(restored["configOptions"], selection["configOptions"]);
    drop(client.input);
    assert!(process.wait().await.unwrap().success());
    assert!(calls.try_recv().is_err());
    stop.stop(true).await;
}
