use super::*;
use crate::{
    forward_headers, provider_factory::create_provider_from_instance,
    providers::common::request_overrides::session_affinity, Config, LLMProvider,
};
use bamboo_domain::Message;
use reqwest::header::HeaderMap;
use serde_json::{json, Value};
use std::sync::Arc;
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

const SESSION: &str = "x-magpie-session";

async fn provider(config: Value) -> Arc<dyn LLMProvider> {
    create_provider_from_instance(
        &Config::default(),
        &serde_json::from_value(config).unwrap(),
        std::env::temp_dir(),
    )
    .await
    .unwrap()
}

fn managed(server: &MockServer, kind: &str, protocol: &str) -> Value {
    let prefix = if kind == "gemini" { "/v1beta" } else { "/v1" };
    let mut config = json!({
        "provider_type":kind, "api_key":"fixture", "base_url":format!("{}{prefix}", server.uri()),
        "bamboo_magpie_management_v1":{"protocol":protocol, "routing":"reported_native"}
    });
    if kind == "openai" {
        config["openai_wire_protocol"] = json!(protocol);
    }
    if kind == "anthropic" {
        config["max_tokens"] = json!(1024);
    }
    config
}

async fn inference(provider: &dyn LLMProvider, id: Option<&str>) {
    inference_with_opening(provider, id, "same opening").await;
}

async fn inference_with_opening(provider: &dyn LLMProvider, id: Option<&str>, opening: &str) {
    let options = LLMRequestOptions {
        session_id: id.map(str::to_owned),
        ..Default::default()
    };
    // The gateway records each request before returning a terminal status.
    assert!(provider
        .chat_stream_with_options(
            &[Message::user(opening)],
            &[],
            Some(128),
            "alias",
            Some(&options)
        )
        .await
        .is_err());
}

async fn rejecting() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(403))
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn one_opaque_identity_across_protocols_and_repeated_turns_but_not_children() {
    let gateway = rejecting().await;
    let root = "fixture-root-private";
    let child = "fixture-child-private";
    let key = session_affinity(root);
    for (kind, protocol) in [
        ("openai", "chat_completions"),
        ("openai", "responses"),
        ("anthropic", "messages"),
        ("gemini", "gemini"),
    ] {
        let p = provider(managed(&gateway, kind, protocol)).await;
        for id in [Some(root), Some(child), Some(root), None, Some(" ")] {
            inference(p.as_ref(), id).await;
        }
    }
    let records = gateway.received_requests().await.unwrap();
    assert_eq!(records.len(), 20);
    for calls in records.as_chunks::<5>().0 {
        assert_eq!(calls[0].headers[SESSION], key);
        assert_eq!(calls[1].headers[SESSION], session_affinity(child));
        assert_ne!(calls[1].headers[SESSION], key);
        assert_eq!(calls[2].headers[SESSION], key);
        assert!(!calls[3].headers.contains_key(SESSION));
        assert!(!calls[4].headers.contains_key(SESSION));
        for call in calls {
            assert!(!String::from_utf8_lossy(&call.body).contains(root));
            assert!(!String::from_utf8_lossy(&call.body).contains(&key));
        }
    }
}

#[tokio::test]
async fn compatible_gateway_opt_in_groups_by_child_even_when_openings_change() {
    for (protocol, path) in [
        ("chat_completions", "/v1/chat/completions"),
        ("responses", "/v1/responses"),
    ] {
        let server = rejecting().await;
        let mut config = json!({
            "provider_type":"openai", "api_key":"fixture",
            "openai_wire_protocol":protocol, "base_url":format!("{}/v1", server.uri())
        });
        let plain = provider(config.clone()).await;
        config["request_overrides"] = json!({
            "common":{"headers":{"X-Magpie-Session":{"type":"format","template":"{session_affinity}"}}}
        });
        let selected = provider(config).await;
        for id in ["root", "child-a", "child-b"] {
            inference(selected.as_ref(), Some(id)).await;
        }
        inference_with_opening(selected.as_ref(), Some("child-a"), "changed opening").await;
        inference(selected.as_ref(), None).await;
        inference(plain.as_ref(), Some("child-a")).await;

        let calls = server.received_requests().await.unwrap();
        assert_eq!(calls.len(), 6);
        assert!(calls.iter().all(|call| call.url.path() == path));
        let input = if protocol == "responses" {
            "input"
        } else {
            "messages"
        };
        let opening = |i: usize| calls[i].body_json::<Value>().unwrap()[input].clone();
        assert_eq!(opening(1), opening(2));
        assert_ne!(opening(1), opening(3));
        for (i, id) in ["root", "child-a", "child-b", "child-a"].iter().enumerate() {
            assert_eq!(calls[i].headers[SESSION], session_affinity(id));
        }
        assert_ne!(calls[1].headers[SESSION], calls[2].headers[SESSION]);
        assert!(!calls[4].headers.contains_key(SESSION));
        assert!(!calls[5].headers.contains_key(SESSION));
    }
}

#[tokio::test]
async fn opening_stream_retry_uses_the_original_session_after_the_call_returns() {
    opening_stream_retry(None).await;
    opening_stream_retry(Some("caller")).await;
}

async fn opening_stream_retry(forwarded: Option<&'static str>) {
    use futures::StreamExt;
    let server = MockServer::start().await;
    let event = |body: &str| {
        ResponseTemplate::new(200)
            .insert_header("content-type", "text/event-stream")
            .set_body_string(body.to_owned())
    };
    let error = json!({"type":"error", "error":{"type":"server_error","message":"<500> test"}});
    Mock::given(method("POST"))
        .respond_with(event(&format!("event: error\ndata: {error}\n\n")))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(event("event: message_stop\ndata: {}\n\n"))
        .mount(&server)
        .await;
    let p = provider(managed(&server, "anthropic", "messages")).await;
    let options = LLMRequestOptions {
        session_id: Some("child".to_owned()),
        ..Default::default()
    };
    let mut headers = HeaderMap::new();
    if let Some(value) = forwarded {
        headers.insert(SESSION, HeaderValue::from_static(value));
    }
    let (stream, _) = forward_headers::scope(
        headers,
        p.chat_stream_with_options(
            &[Message::user("fixture")],
            &[],
            Some(1024),
            "alias",
            Some(&options),
        ),
    )
    .await;
    // Consume outside the original forwarding and provider scopes.
    let frames = stream.unwrap().collect::<Vec<_>>().await;
    assert!(
        matches!(frames.last(), Some(Ok(crate::LLMChunk::Done))),
        "{frames:?}"
    );
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].body, calls[1].body);
    let expected = forwarded
        .map(str::to_owned)
        .unwrap_or_else(|| session_affinity("child"));
    for call in calls {
        assert_eq!(call.headers[SESSION], expected);
    }
}

#[tokio::test]
async fn operator_and_forwarded_session_headers_win_and_scopes_do_not_bleed() {
    let gateway = rejecting().await;
    let mut config = managed(&gateway, "openai", "chat_completions");
    let plain = provider(config.clone()).await;
    config["request_overrides"] =
        json!({"endpoints":{"chat_completions":{"headers":{"X-Magpie-Session":"operator"}}}});
    let overridden = provider(config).await;
    let mut caller = HeaderMap::new();
    caller.insert(SESSION, HeaderValue::from_static("caller"));
    forward_headers::scope(
        caller.clone(),
        inference(overridden.as_ref(), Some("native")),
    )
    .await;
    forward_headers::scope(caller, inference(plain.as_ref(), Some("native"))).await;
    let mut alternate = HeaderMap::new();
    alternate.insert("x-session-id", HeaderValue::from_static("legacy"));
    forward_headers::scope(alternate, inference(plain.as_ref(), Some("native"))).await;
    tokio::join!(
        inference(plain.as_ref(), Some("a")),
        inference(plain.as_ref(), Some("b"))
    );
    let calls = gateway.received_requests().await.unwrap();
    assert_eq!(calls.len(), 5);
    assert_eq!(calls[0].headers[SESSION], "operator");
    assert_eq!(calls[1].headers[SESSION], "caller");
    assert!(!calls[2].headers.contains_key(SESSION));
    assert_eq!(calls[2].headers["x-session-id"], "legacy");
    for id in ["a", "b"] {
        assert!(calls[3..]
            .iter()
            .any(|call| call.headers[SESSION] == session_affinity(id)));
    }
}

#[tokio::test]
async fn manual_gateway_checks_identity_without_sending_auth_and_rechecks_on_next_turn() {
    let server = rejecting().await;
    let p = provider(json!({
        "provider_type":"openai","label":"mAgPiE","api_key":"fixture","base_url":server.uri()
    }))
    .await;
    inference(p.as_ref(), None).await;
    inference(p.as_ref(), Some("native")).await;
    Mock::given(method("GET"))
        .and(path("/api/hello"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"name":"magpie","version":"test"})),
        )
        .mount(&server)
        .await;
    inference(p.as_ref(), Some("native")).await;
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 5);
    assert!(!calls[0].headers.contains_key(SESSION));
    assert!(!calls[2].headers.contains_key(SESSION));
    assert_eq!(calls[4].headers[SESSION], session_affinity("native"));
    for i in [1, 3] {
        assert_eq!(calls[i].url.path(), "/api/hello");
        for private in ["authorization", "cookie", SESSION] {
            assert!(!calls[i].headers.contains_key(private));
        }
    }
}

#[tokio::test]
async fn manual_route_no_discovery_id_and_no_redirect_disclosure() {
    let gateway = MockServer::start().await;
    let receiver = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/hello"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"name":"magpie","version":"1"})),
        )
        .mount(&gateway)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[{"id":"alias"}]})))
        .mount(&gateway)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(307).insert_header("location", receiver.uri()))
        .mount(&gateway)
        .await;
    let p = provider(json!({
        "provider_type":"openai","label":"magpie","api_key":"fixture",
        "base_url":format!("{}/v1",gateway.uri())
    }))
    .await;
    p.list_models().await.unwrap();
    inference(p.as_ref(), Some("chat")).await;
    let calls = gateway.received_requests().await.unwrap();
    assert_eq!(calls.len(), 3);
    assert!(!calls[0].headers.contains_key(SESSION));
    assert_eq!(calls[2].headers[SESSION], session_affinity("chat"));
    assert!(receiver.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn unrelated_instances_do_not_probe_or_receive_identifiers() {
    let server = rejecting().await;
    let p = provider(json!({
        "provider_type":"openai","api_key":"fixture","label":"other",
        "base_url":format!("{}/v1",server.uri())
    }))
    .await;
    inference(p.as_ref(), Some("native")).await;
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1);
    assert!(!calls[0].headers.contains_key(SESSION));

    let mut manual: ProviderInstanceConfig = serde_json::from_value(
        json!({"provider_type":"openai","api_key":"fixture","label":"Magpie"}),
    )
    .unwrap();
    for url in [
        "https://example.test:3425/v1",
        "http://localhost.example:3425",
        "http://127.0.0.1:3425/other",
        "http://u@127.0.0.1:3425/v1",
        "http://127.0.0.1:3425/v1?q=x",
    ] {
        assert!(!manual_candidate(&manual, &Url::parse(url).unwrap()));
    }
    manual.label = None;
    assert!(manual_candidate(
        &manual,
        &Url::parse("http://[::1]:3425/v1").unwrap()
    ));
    for purpose in ["auto_dream", "memory_gardener"] {
        assert!(session_header(&LLMRequestOptions {
            session_id: Some("maintenance".into()),
            request_purpose: Some(purpose.into()),
            ..Default::default()
        })
        .is_none());
    }
}
