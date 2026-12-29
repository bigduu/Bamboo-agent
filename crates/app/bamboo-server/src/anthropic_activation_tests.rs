//! Actual Anthropic Messages activation through the Native receipt path.
use super::*;

#[path = "selected_anthropic_messages_tests.rs"]
mod selected_anthropic_messages_tests;

#[actix_web::test]
async fn anthropic_activation_actual_messages_receipt_starts_anthropic_root_and_exact_output() {
    ReceiptApi::Messages
        .assert_selected_output(
            "anthropic-activation-real",
            "anthropic-real",
            "ANTHROPIC_SELECTED_INPUT",
            "ANTHROPIC_SIBLING_PENDING",
        )
        .await;
}

#[actix_web::test]
async fn anthropic_activation_real_skills_eof_then_action_without_openai_provider() {
    ReceiptApi::Messages
        .assert_skill_eof(
            "anthropic-activation-skills",
            "anthropic-skills",
            "ANTHROPIC_SKILL_SIBLING",
        )
        .await;
}

#[actix_web::test]
async fn anthropic_activation_shares_native_chat_idempotency_exact_cancel_and_output_lifetime() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = OutputProvider::new(false);
    let state = ReceiptApi::Messages
        .state(home.path(), provider.clone())
        .await;
    let id = "anthropic-shared-operation";
    seed(&state, id).await;
    let sibling = chat(&state, id, "ANTHROPIC_CANCEL_SIBLING").await;
    let selected = chat(&state, id, "ANTHROPIC_CANCEL_PREFIX").await;
    let (receipt, live) = visible_activation(
        ReceiptApi::Messages.endpoint(),
        &state,
        id,
        &selected,
        "three-entry-operation",
        "ANTHROPIC_CANCEL_PREFIX",
        &provider,
    )
    .await;
    let run = receipt["run_id"].as_str().unwrap();
    // This is the original Native key/request identity, not a vendor cache.
    let (status, native, _) = request_headers(
        &state,
        "/api/v1/chat",
        serde_json::json!({"action":"resume","session_id":id,"execution":{}}),
        &receipt_headers(&selected, "three-entry-operation"),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{native}");
    assert_eq!(native["run_id"], run);
    let (status, chat_replay, _) = request_headers(
        &state,
        "/openai/v1/chat/completions",
        activation_body(),
        &activation_headers(&selected, "three-entry-operation", id),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{chat_replay}");
    assert_eq!(chat_replay, receipt);
    let (status, replay, _) = request_headers(
        &state,
        MESSAGES,
        json!({"model":"bamboo-agent","messages":[],"stream":false,"tools":[]}),
        &activation_headers(&selected, "three-entry-operation", id),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{replay}");
    assert_eq!(replay, receipt);
    let (status, conflict, _) = request_headers(
        &state,
        MESSAGES,
        anthropic_body(),
        &activation_headers(&sibling, "three-entry-operation", id),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["error"]["code"], "idempotency_key_conflict");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    assert!(!state.agent_runners.read().await[id]
        .cancel_token
        .is_cancelled());
    let (status, stopped, _) = request_headers(
        &state,
        receipt["cancel_url"].as_str().unwrap(),
        json!({}),
        &[("Bamboo-Run-Id", run.to_owned())],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    provider.release.notify_one();
    assert!(matches!(done(&state, id).await, AgentStatus::Cancelled));
    wait_for_output_finalization(&state, id).await;
    let (status, cancelled) =
        output(&state, id, run, selected["session_created_at"].as_str()).await;
    assert_eq!(status, StatusCode::OK, "{cancelled}");
    assert_eq!(cancelled["runner_status"], "cancelled");
    assert_eq!(cancelled["output"]["messages"], live["output"]["messages"]);
    assert!(!cancelled.to_string().contains("ANTHROPIC_CANCEL_SIBLING"));
    assert!(!cancelled
        .to_string()
        .contains("PRIVATE_REASONING_NOT_OUTPUT"));
    assert_eq!(state.session_inbox.inspect(id).await.unwrap().pending, 1);
    state.agent_runners.write().await.remove(id);
    let (status, replay, _) = request_headers(
        &state,
        MESSAGES,
        anthropic_body(),
        &activation_headers(&selected, "three-entry-operation", id),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(replay, receipt);
    assert_eq!(
        output(&state, id, run, selected["session_created_at"].as_str()).await,
        (StatusCode::OK, cancelled)
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn anthropic_activation_real_coordinator_409_output_410_and_stale_cancel_never_adopt() {
    ReceiptApi::Messages
        .assert_coordinator(
            "anthropic-coordinator",
            "anthropic-bootstrap",
            "ANTHROPIC_BOOTSTRAP",
            "ANTHROPIC_AUTOMATIC_OWNER",
            "no-anthropic-adoption",
        )
        .await;
}

#[actix_web::test]
async fn anthropic_activation_native_request_body_headers_and_owner_ceiling_fail_closed() {
    use bamboo_engine::external_agents::actor_adapter::CodexRunTokenAuthority as _;
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = OutputProvider::new(false);
    let state = ReceiptApi::Messages
        .state(home.path(), provider.clone())
        .await;
    defer_root_activation(&state).await;
    let id = "anthropic-validation";
    seed(&state, id).await;
    let input = chat(&state, id, "ANTHROPIC_KEEP_PENDING").await;
    let headers = activation_headers(&input, "anthropic-validation", id);
    let variants = [
        json!({"model":"claude-sonnet"}),
        json!({"messages":[{"role":"user","content":"NEW_TRANSCRIPT_IS_NOT_INPUT"}]}),
        json!({"system":"SYSTEM_IS_NOT_AUTHORITY"}),
        json!({"system":[{"type":"text","text":"BLOCKS_ARE_NOT_AUTHORITY"}]}),
        json!({"max_tokens":1}),
        json!({"max_tokens":0}),
        json!({"temperature":0}),
        json!({"top_p":0}),
        json!({"top_k":0}),
        json!({"stop_sequences":[]}),
        json!({"stream":true}),
        json!({"tools":[{"name":"FakeTool","input_schema":{"type":"object"}}]}),
        json!({"tool_choice":"auto"}),
        json!({"tool_choice":{"type":"tool","name":"FakeTool"}}),
        json!({"thinking":{"type":"enabled","budget_tokens":1}}),
        json!({"stream_options":{"include_usage":true}}),
        json!({"system":null}),
        json!({"max_tokens":null}),
        json!({"temperature":null}),
        json!({"top_p":null}),
        json!({"top_k":null}),
        json!({"stop_sequences":null}),
        json!({"stream":null}),
        json!({"tools":null}),
        json!({"tool_choice":null}),
        json!({"no_human_approver":true}),
        json!({"run_budget":{"max_rounds":999999}}),
    ];
    for fields in variants {
        let mut body = anthropic_body();
        body.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let (status, rejected, _) = request_headers(&state, MESSAGES, body, &headers).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
        assert_eq!(
            rejected["error"]["code"],
            "unsupported_bamboo_activation_body"
        );
    }
    for missing in [
        "Bamboo-Activation",
        "Bamboo-Session-Id",
        "Bamboo-Input-Id",
        "Bamboo-Ingress-Seq",
        "Bamboo-Session-Created-At",
        "Idempotency-Key",
    ] {
        let partial = headers
            .iter()
            .filter(|(name, _)| *name != missing)
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(
            request_headers(&state, MESSAGES, anthropic_body(), &partial)
                .await
                .0,
            StatusCode::BAD_REQUEST,
            "missing{missing}"
        );
    }
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::configure_routes),
    )
    .await;
    for duplicate in [
        "Bamboo-Activation",
        "Bamboo-Session-Id",
        "Bamboo-Input-Id",
        "Bamboo-Ingress-Seq",
        "Bamboo-Session-Created-At",
        "Idempotency-Key",
    ] {
        let mut req = test::TestRequest::post()
            .uri(MESSAGES)
            .peer_addr("127.0.0.1:5700".parse().unwrap())
            .set_json(anthropic_body());
        for (name, value) in &headers {
            req = req.insert_header((*name, value.as_str()));
        }
        req = req.append_header((
            duplicate,
            headers
                .iter()
                .find(|(name, _)| *name == duplicate)
                .unwrap()
                .1
                .as_str(),
        ));
        assert_eq!(
            test::call_service(&app, req.to_request()).await.status(),
            StatusCode::BAD_REQUEST,
            "duplicate{duplicate}"
        );
    }
    let mut stale = input.clone();
    stale["session_created_at"] = json!(chrono::Utc::now());
    assert_eq!(
        request_headers(
            &state,
            MESSAGES,
            anthropic_body(),
            &activation_headers(&stale, "anthropic-stale-birth", id)
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    let issued = state
        .codex_run_tokens
        .issue("anthropic-worker-only")
        .unwrap();
    for (peer, token, expected) in [
        (
            "127.0.0.1:5700",
            Some(issued.token),
            StatusCode::UNAUTHORIZED,
        ),
        ("203.0.113.4:5700", None, StatusCode::FORBIDDEN),
    ] {
        let mut req = test::TestRequest::post()
            .uri(MESSAGES)
            .peer_addr(peer.parse().unwrap())
            .insert_header(("Host", "remote.example"))
            .set_json(anthropic_body());
        for (name, value) in &headers {
            req = req.insert_header((*name, value.as_str()));
        }
        if let Some(token) = token {
            req = req.insert_header(("Authorization", format!("Bearer {token}")));
        }
        assert_eq!(
            test::call_service(&app, req.to_request()).await.status(),
            expected
        );
    }
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    assert_eq!(state.session_inbox.inspect(id).await.unwrap().pending, 1);
    no_running(&state, id).await;
}

#[actix_web::test]
async fn anthropic_activation_plain_messages_sse_remains_stateless_and_activation_stream_rejects() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = OutputProvider::new(false);
    let state = ReceiptApi::Messages
        .state(home.path(), provider.clone())
        .await;
    defer_root_activation(&state).await;
    let id = "anthropic-original-sse";
    seed(&state, id).await;
    let input = chat(&state, id, "SSE_MUST_NOT_CONSUME_PENDING").await;
    let (status, rejected, _) = request_headers(
        &state,
        MESSAGES,
        json!({"model":"bamboo-agent","messages":[],"stream":true}),
        &activation_headers(&input, "anthropic-stream-unsupported", id),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::configure_routes),
    )
    .await;
    provider.release.notify_one();
    let req=test::TestRequest::post().uri(MESSAGES).peer_addr("127.0.0.1:5700".parse().unwrap()).insert_header(("Idempotency-Key","ordinary-anthropic-only")).set_json(json!({"model":"claude-sonnet","messages":[{"role":"user","content":"ordinary Anthropic SSE"}],"max_tokens":16,"stream":true})).to_request();
    let response = test::call_service(&app, req).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "text/event-stream"
    );
    let bytes = test::read_body(response).await;
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(
        text.contains("message_start")
            && text.contains("message_stop")
            && text.contains("visible answer for ordinary Anthropic SSE"),
        "{text}"
    );
    assert!(!text.contains("bamboo.activation") && !text.contains("SSE_MUST_NOT_CONSUME_PENDING"));
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    // Strict extension parsing must not change ordinary DTO null/default or
    // duplicate-known-field behavior; this still uses the original extractor.
    provider.release.notify_one();
    let (status, ordinary, _) = request_headers(&state, MESSAGES,
        json!({"model":"claude-sonnet","messages":[{"role":"user","content":"ordinary Anthropic null defaults"}],
            "system":null,"max_tokens":null,"temperature":null,"top_p":null,"top_k":null,
            "stop_sequences":null,"stream":null,"tools":null,"tool_choice":null}), &[]).await;
    assert_eq!(status, StatusCode::OK, "{ordinary}");
    assert_eq!(ordinary["type"], "message");
    assert!(ordinary
        .to_string()
        .contains("visible answer for ordinary Anthropic null defaults"));
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    let duplicate = test::TestRequest::post().uri(MESSAGES)
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .insert_header(("Content-Type", "application/json"))
        .set_payload(r#"{"model":"claude-sonnet","model":"claude-sonnet","messages":[{"role":"user","content":"duplicate must not forward"}]}"#)
        .to_request();
    assert_eq!(
        test::call_service(&app, duplicate).await.status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);

    assert_eq!(state.session_inbox.inspect(id).await.unwrap().pending, 1);
    no_running(&state, id).await;
}
