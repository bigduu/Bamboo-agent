use super::{fixture_http_client, post_control, start_host};
use actix_web::{web, App, HttpResponse, HttpServer};
use bamboo_domain::{ActorActivationStatus, ActorDirectoryEntry, SessionInboxPort};
use bamboo_storage::{FileSessionInbox, SessionStoreV2};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    sync::Mutex,
    time::Duration,
};

const SESSION: &str = "ordinary-responses-prefix";
const MODEL: &str = "gpt-5.6";
const FAST: &str = "prefix-fixture-fast";
const READ_CALL: &str = "call_prefix_fixture_read";
const READ_RESULT: &str = "TOOL_PREFIX_READ_RESULT";

struct Fixture {
    requests: Mutex<Vec<Value>>,
    read_path: PathBuf,
}

async fn responses(request: web::Json<Value>, fixture: web::Data<Fixture>) -> HttpResponse {
    assert_eq!(request["model"], MODEL);
    assert_eq!(request["stream"], true);
    let turn = {
        let mut entries = fixture.requests.lock().unwrap();
        assert!(entries.len() < 6, "unexpected Responses request");
        entries.push(request.into_inner());
        entries.len()
    };
    let id = format!("resp_fixture_{turn}");
    let events = if turn == 4 {
        let call = json!({
            "type":"function_call","id":"fc_prefix_fixture_read","call_id":READ_CALL,"name":"Read",
            "arguments":json!({"file_path":fixture.read_path}).to_string(),
        });
        vec![
            json!({"type":"response.output_item.added","output_index":0,"item":call}),
            json!({"type":"response.output_item.done","output_index":0,"item":call}),
            json!({"type":"response.completed","response":{"id":id,"output":[call]}}),
        ]
    } else {
        vec![
            json!({"type":"response.output_text.delta","delta":format!("fixture reply {turn}")}),
            json!({"type":"response.completed","response":{"id":id}}),
        ]
    };
    let body: String = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect();
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .body(body)
}

async fn wait_for_reply(client: &reqwest::Client, base: &str, turn: usize) {
    let reply = format!("fixture reply {turn}");
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let result = client
                .get(format!("{base}/sessions/{SESSION}"))
                .send()
                .await
                .unwrap();
            if result.status().is_success() {
                let status: Value = result.json().await.unwrap();
                let session = status.get("session").unwrap_or(&status);
                if session["last_run_status"] == "completed" && session["is_running"] != true {
                    let history: Value = client
                        .get(format!("{base}/history/{SESSION}"))
                        .send()
                        .await
                        .unwrap()
                        .error_for_status()
                        .unwrap()
                        .json()
                        .await
                        .unwrap();
                    if history["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|message| {
                            message["role"] == "assistant" && message["content"] == reply
                        })
                    {
                        return;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("turn {turn} did not complete"));
}

async fn follow_up(client: &reqwest::Client, base: &str, message: &str, response: usize) {
    post_control(
        client,
        &format!("{base}/chat"),
        &json!({"session_id":SESSION,"message":message}),
    )
    .await
    .unwrap_or_else(|error| panic!("start follow-up for response {response}: {error}"));
    wait_for_reply(client, base, response).await;
}

async fn wait_for_root_release(data: &Path) {
    let store = SessionStoreV2::shared_for_test(data.to_path_buf()).await;
    let inbox = FileSessionInbox::new(store, Default::default());
    let authority_path = data
        .join("sessions")
        .join(SESSION)
        .join("actor-authority.json");
    let mut last_status = None;
    let mut last_backlog = None;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            // Observe the canonical row without initializing or repairing it.
            let bytes = tokio::fs::read(&authority_path).await.unwrap();
            let authority: ActorDirectoryEntry = serde_json::from_slice(&bytes).unwrap();
            authority.validate().unwrap();
            last_status = authority.activation.map(|activation| activation.status);
            if last_status == Some(ActorActivationStatus::Succeeded) {
                let backlog = inbox.inspect(SESSION).await.unwrap();
                last_backlog = Some(backlog);
                if backlog.pending == 0 && backlog.claimed == 0 {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("Root did not release execution before restart: activation={last_status:?}, inbox={last_backlog:?}")
    });
}

async fn change_root_tool_authority(client: &reqwest::Client, base: &str) {
    let session_url = format!("{base}/sessions/{SESSION}");
    let detail: Value = client
        .get(&session_url)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let session = &detail["session"];
    let epoch = session["root_mode_transition_epoch"].as_u64().unwrap();
    let operation_url = format!(
        "{session_url}/root-mode-operations/{epoch}:{}",
        uuid::Uuid::new_v4()
    );
    let request = json!({
        "birth_token":session["root_mode_birth_token"],"expected_epoch":epoch,"thinking_mode":"ultra",
    });
    let committed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let response = client
                .post(&operation_url)
                .json(&request)
                .send()
                .await
                .unwrap();
            let status = response.status();
            let body: Value = response.json().await.unwrap();
            if status == reqwest::StatusCode::CONFLICT
                && body["error"]["code"] == "root_chat_mode_pinned"
            {
                tokio::time::sleep(Duration::from_millis(30)).await;
                continue;
            }
            assert!(
                status.is_success(),
                "Root tool authority did not change: {body}"
            );
            break body;
        }
    })
    .await
    .expect("Root tool authority remained pinned");
    assert_eq!(committed["status"], "committed");
    assert_eq!(committed["thinking_mode_at_completion"], "ultra");
    assert_eq!(committed["resulting_epoch"], epoch + 1);
    assert_eq!(committed["root_tool_authority_revision"], 1);
}

#[actix_web::test]
async fn ordinary_project_responses_preserves_exact_input() {
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path();
    let workspace = data.join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let read_path = workspace.join("fixture.txt");
    std::fs::write(&read_path, READ_RESULT).unwrap();
    let fixture = web::Data::new(Fixture {
        requests: Mutex::new(Vec::new()),
        read_path: read_path.canonicalize().unwrap(),
    });
    let recorder = fixture.clone();
    let provider = HttpServer::new(move || {
        App::new()
            .app_data(recorder.clone())
            .route("/v1/responses", web::post().to(responses))
            .route(
                "/v1/chat/completions",
                web::post().to(|| async {
                    let chunk = json!({
                        "id":"prefix-fixture-fast","object":"chat.completion.chunk",
                        "choices":[{"index":0,"delta":{"content":"Fixture session"},"finish_reason":"stop"}],
                    });
                    HttpResponse::Ok()
                        .content_type("text/event-stream")
                        .body(format!("data: {chunk}\n\ndata: [DONE]\n\n"))
                }),
            )
            .route(
                "/v1/models",
                web::get().to(|| async {
                    HttpResponse::Ok().json(json!({"data":[{"id":MODEL},{"id":FAST}]}))
                }),
            )
    })
    .workers(1)
    .bind(("127.0.0.1", 0))
    .unwrap();
    let provider_url = format!("http://{}/v1", provider.addrs()[0]);
    let provider = provider.run();
    let handle = provider.handle();
    actix_web::rt::spawn(provider);

    // Keep the Project Tickets guide in the prefix before and after restart.
    // Only ticket creation is required for this guide.
    std::fs::write(
        data.join("config.json"),
        serde_json::to_vec(&json!({
            "provider":"openai",
            "features":{"provider_model_ref":true,"ticket_mutation":true,"ticket_dispatch":false},
            "providers":{"openai":{
                "api_key":"synthetic-responses-prefix-key","base_url":provider_url,
                "model":MODEL,"fast_model":FAST,"runtime_models":[MODEL,FAST],
                "responses_only_models":[MODEL],"explicit_prompt_cache":true,
            }},
            "defaults":{"chat":{"provider":"openai","model":MODEL},
                "fast":{"provider":"openai","model":FAST}},
        }))
        .unwrap(),
    )
    .unwrap();

    let client = fixture_http_client();
    let mut host = start_host(data, 1);
    let base = host.ready(&client).await.unwrap();
    let project: Value = client
        .post(format!("{base}/projects"))
        .json(&json!({"name":"Responses prefix fixture","project_path":workspace}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    post_control(
        &client,
        &format!("{base}/chat"),
        &json!({
            "session_id":SESSION,"message":"FIRST_USER_PREFIX_PROBE ".repeat(1200),
            "provider":"openai","model":MODEL,"model_ref":{"provider":"openai","model":MODEL},
            "thinking_mode":"standard","permission_mode":"auto","workspace_path":workspace,
            "project_id":project["id"],
        }),
    )
    .await
    .unwrap_or_else(|error| panic!("start first turn: {error}"));
    wait_for_reply(&client, &base, 1).await;
    follow_up(&client, &base, "SECOND_USER_PREFIX_PROBE", 2).await;
    // History can expose the reply before the Actor and Inbox finish the turn.
    wait_for_root_release(data).await;
    drop(host);
    let mut restarted = start_host(data, 2);
    let base = restarted.ready(&client).await.unwrap();
    follow_up(&client, &base, "THIRD_USER_PREFIX_PROBE_AFTER_RESTART", 3).await;
    follow_up(&client, &base, "FOURTH_USER_PREFIX_PROBE_WITH_READ_TOOL", 5).await;
    change_root_tool_authority(&client, &base).await;
    follow_up(&client, &base, "FIFTH_USER_AFTER_TOOL_AUTHORITY_CHANGED", 6).await;
    let requests = fixture.requests.lock().unwrap().clone();
    handle.stop(false).await;
    assert_eq!(requests.len(), 6);
    let (ordinary, changed) = requests.split_at(5);
    for request in ordinary {
        assert_eq!(request["prompt_cache_options"]["mode"], "implicit");
        assert!(request["prompt_cache_key"]
            .as_str()
            .is_some_and(|key| !key.is_empty()));
        assert_eq!(request["prompt_cache_key"], requests[0]["prompt_cache_key"]);
        assert_eq!(request["tools"], requests[0]["tools"]);
        let input = request["input"].as_array().unwrap();
        for title in [
            "On-demand memory",
            "On-demand Session coordination",
            "Project Tickets",
        ] {
            assert_eq!(
                input
                    .iter()
                    .filter(|item| item["content"]
                        .as_str()
                        .is_some_and(|text| { text.contains(&format!("title: {title}\n")) }))
                    .count(),
                1,
                "current {title} guidance must be present once"
            );
        }
    }
    for pair in ordinary.windows(2) {
        let previous = pair[0]["input"].as_array().unwrap();
        let next = pair[1]["input"].as_array().unwrap();
        assert!(next.len() > previous.len());
        let common = previous
            .iter()
            .zip(next)
            .take_while(|(left, right)| left == right)
            .count();
        assert_eq!(
            common,
            previous.len(),
            "previous Responses input must be an exact prefix"
        );
    }
    let before = ordinary[4]["input"].as_array().unwrap();
    let call = before
        .iter()
        .position(|item| {
            item["type"] == "function_call"
                && item["call_id"] == READ_CALL
                && item["name"] == "Read"
        })
        .expect("Read call replay");
    assert!(before[call + 1..]
        .iter()
        .any(|item| item["type"] == "function_call_output"
            && item["call_id"] == READ_CALL
            && item["output"]
                .as_str()
                .is_some_and(|text| text.contains(READ_RESULT))));
    let after = changed[0]["input"].as_array().unwrap();
    assert!(
        !after.starts_with(before),
        "the authority change must break prefix reuse"
    );
    assert!(before.iter().any(|item| item["content"]
        .as_str()
        .is_some_and(|text| text.contains("prefix_epoch: 0\n"))));
    assert!(after.iter().any(|item| item["content"]
        .as_str()
        .is_some_and(|text| text.contains("context_type: root_orchestration\n")
            && text.contains("prefix_epoch: 1\n"))));
}
