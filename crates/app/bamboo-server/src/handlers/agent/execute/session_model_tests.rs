use super::*;

#[actix_web::test]
async fn live_model_selection_applies_to_next_tool_round_and_survives_completion() {
    use actix_web::{App, HttpRequest, HttpResponse, HttpServer};
    use bamboo_domain::{ProviderModelRef, ReasoningEffort};
    use serde_json::{json, Value};
    use std::time::Duration;
    use tokio::sync::{mpsc, oneshot};

    // Each captured HTTP request stays in flight until the test releases it.
    type Call = (String, Value, oneshot::Sender<(StatusCode, String)>);
    let (calls, mut incoming) = mpsc::unbounded_channel::<Call>();
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(calls.clone()))
            .default_service(web::post().to(
                |req: HttpRequest,
                 body: web::Json<Value>,
                 calls: web::Data<mpsc::UnboundedSender<Call>>| async move {
                    let (send, response) = oneshot::channel();
                    calls
                        .send((req.path().to_owned(), body.into_inner(), send))
                        .unwrap();
                    let (status, body) = response.await.unwrap();
                    let mut reply = HttpResponse::build(status);
                    if status == StatusCode::TOO_MANY_REQUESTS {
                        reply.insert_header(("retry-after", "30"));
                    }
                    reply.content_type("text/event-stream").body(body)
                },
            ))
    })
    .workers(1)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    actix_web::rt::spawn(server);

    let (home, state, _) = state_with_provider(None, Arc::new(LocalProvider)).await;
    state
        .session_activation_router
        .set_spawner(Arc::new(ManualHttpOnly))
        .await;
    let mut config = state.config.read().await.clone();
    config.provider = "first".into();
    config.default_provider_instance = Some("first".into());
    config.features.provider_model_ref = true;
    config.defaults = Some(
        serde_json::from_value(json!({
            "chat":{"provider":"first","model":"model-a"}
        }))
        .unwrap(),
    );
    for (id, model) in [("first", "model-a"), ("second", "model-b")] {
        config.provider_instances.insert(
            id.into(),
            serde_json::from_value(json!({
                "provider_type":"openai", "enabled":true, "api_key":"local-test",
                "base_url":format!("http://{address}/{id}"), "model":model,
                "runtime_models":[model], "reasoning_effort":"low"
            }))
            .unwrap(),
        );
    }
    let registry = ProviderRegistry::from_config(&config, home.path().into())
        .await
        .unwrap();
    state.provider_registry.replace_with(registry);
    *state.config.write().await = config;

    let id = "live-model-selection";
    let mut session = owned_http_session(&state, id);
    let initial = ProviderModelRef::new("first", "model-a");
    bamboo_engine::session_app::provider_model::persist_model_ref(&mut session, &initial);
    session.reasoning_effort = Some(ReasoningEffort::Low);
    session.add_message(bamboo_agent_core::Message::user(
        "Inspect the workspace and report.",
    ));
    state.storage.save_session(&session).await.unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .route(
                "/sessions/{id}",
                web::patch().to(crate::handlers::agent::sessions::patch_session),
            )
            .route(
                "/chat",
                web::post().to(crate::handlers::agent::chat::submit),
            ),
    )
    .await;
    let uri = format!("/sessions/{id}");
    let (status, body) = execute(&state, id, Some("first")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    async fn next_call(receiver: &mut mpsc::UnboundedReceiver<Call>) -> Call {
        tokio::time::timeout(Duration::from_secs(20), receiver.recv())
            .await
            .expect("next provider request")
            .unwrap()
    }
    let (first, body, respond) = next_call(&mut incoming).await;
    assert!(first.starts_with("/first/"), "{first}");
    assert_eq!(body["model"], "model-a");
    assert_eq!(body["reasoning_effort"], "low");
    let invalid = test::call_service(
        &app,
        test::TestRequest::patch()
            .uri(&uri)
            .set_json(json!({"provider":"missing-provider"}))
            .to_request(),
    )
    .await;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    let patched = test::call_service(
        &app,
        test::TestRequest::patch()
            .uri(&uri)
            .set_json(json!({
                "model_ref":{"provider":"second","model":"model-b"},
                "reasoning_effort":"high"
            }))
            .to_request(),
    )
    .await;
    let status = patched.status();
    let saved: Value = test::read_body_json(patched).await;
    assert!(status.is_success(), "{status} {saved}");
    assert_eq!(saved["session"]["live_model_selection"], true);
    assert_eq!(saved["session"]["is_running"], true);
    assert_eq!(saved["session"]["reasoning_effort"], "high");
    // Use a harmless tool result to force the same execution into its next round.
    fn reply(delta: Value, finish: &str) -> (StatusCode, String) {
        let chunk = json!({"id":"turn","object":"chat.completion.chunk","choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
        (StatusCode::OK, format!("data: {chunk}\n\ndata: [DONE]\n\n"))
    }
    respond
        .send(reply(
            json!({"tool_calls":[{"index":0,"id":"call_list","type":"function",
        "function":{"name":"Task","arguments":"{\"action\":\"list\"}"}}]}),
            "tool_calls",
        ))
        .unwrap();
    let (second, body, respond) = next_call(&mut incoming).await;
    assert!(second.starts_with("/second/"), "{second}");
    assert_eq!(body["model"], "model-b");
    assert_eq!(body["reasoning_effort"], "high");
    assert!(body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|message| message["role"] == "tool" && message["tool_call_id"] == "call_list"));
    let patched = test::call_service(
        &app,
        test::TestRequest::patch()
            .uri(&uri)
            .set_json(json!({"clear_reasoning_effort":true}))
            .to_request(),
    )
    .await;
    assert!(patched.status().is_success());
    respond
        .send(reply(
            json!({"tool_calls":[{"index":0,"id":"call_again","type":"function",
        "function":{"name":"Task","arguments":"{\"action\":\"list\"}"}}]}),
            "tool_calls",
        ))
        .unwrap();
    let (third, body, respond) = next_call(&mut incoming).await;
    assert!(third.starts_with("/second/"), "{third}");
    assert_eq!(body["model"], "model-b");
    assert_eq!(body["reasoning_effort"], "low");
    respond
        .send(reply(json!({"content":"Inspection finished."}), "stop"))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let saved = state.storage.load_session(id).await.unwrap().unwrap();
            let still_running = state
                .agent_runners
                .read()
                .await
                .get(id)
                .is_some_and(|runner| {
                    matches!(runner.status, crate::app_state::AgentStatus::Running)
                });
            if saved.last_run_status().as_deref() == Some("completed")
                && !still_running
                && state
                    .session_activation_router
                    .current_run_id(id)
                    .await
                    .is_none()
            {
                assert_eq!(saved.model, "model-b");
                assert_eq!(saved.provider_name().as_deref(), Some("second"));
                assert_eq!(saved.reasoning_effort, None);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("same run completes with the last confirmed profile");
    // A client with stale composer defaults posts another user turn to the same Session.
    let chat = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/chat")
            .set_json(
                json!({"session_id":id,"message":"Follow up on the inspection.","model":"model-a","execution":{"provider":"first","model":"test-model"}}),
            )
            .to_request(),
    )
    .await;
    let status = chat.status();
    let result: Value = test::read_body_json(chat).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{result}");
    let (fourth, body, respond) = next_call(&mut incoming).await;
    assert!(fourth.starts_with("/second/"), "{fourth}");
    assert_eq!(body["model"], "model-b");
    assert_eq!(body["reasoning_effort"], "low");
    assert!(body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|message| message["content"] == "Inspection finished."));
    // Switch during a real Retry-After, after the transport reported the failed attempt.
    let mut events = state.get_session_event_sender(id).await.subscribe();
    respond
        .send((StatusCode::TOO_MANY_REQUESTS, "{}".into()))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !matches!(
            events.recv().await.unwrap(),
            bamboo_agent_core::AgentEvent::UpstreamRetryScheduled { .. }
        ) {}
    })
    .await
    .expect("second provider entered retry backoff");
    let patched = test::call_service(&app, test::TestRequest::patch().uri(&uri)
        .set_json(json!({"model_ref":{"provider":"first","model":"model-a"},"reasoning_effort":"medium"}))
        .to_request()).await;
    let status = patched.status();
    let saved: Value = test::read_body_json(patched).await;
    assert!(status.is_success(), "{status} {saved}");
    let (fifth, body, respond) = next_call(&mut incoming).await;
    assert!(fifth.starts_with("/first/"), "{fifth}");
    assert_eq!(body["model"], "model-a");
    assert_eq!(body["reasoning_effort"], "medium");
    respond
        .send(reply(json!({"content":"Follow-up finished."}), "stop"))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let saved = state.storage.load_session(id).await.unwrap().unwrap();
            if saved
                .messages
                .iter()
                .any(|message| message.content == "Follow-up finished.")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("follow-up saved on the same Session");
    handle.stop(false).await;
}
