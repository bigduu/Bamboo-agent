use super::*;
use crate::providers::openai::test_events::Events;

pub(super) fn capture() -> (Events, tracing::subscriber::DefaultGuard) {
    let events = Events::new(OUTPUT_LIMIT_TARGET);
    let scope = tracing::subscriber::set_default(events.clone());
    (events, scope)
}

pub(super) fn assert_requests(
    events: &Events,
    requests: &[wiremock::Request],
    planned: Option<u32>,
    state: &str,
) {
    let events = events.captured.lock().unwrap();
    assert_eq!(events.len(), requests.len());
    for (event, request) in events.iter().zip(requests) {
        let protocol = match request.url.path() {
            "/responses" => "responses",
            "/chat/completions" => "chat_completions",
            other => panic!("unexpected endpoint {other}"),
        };
        assert_eq!(event["protocol"], format!("{protocol:?}"));
        assert_eq!(event["wire_limit_state"], format!("{state:?}"));
        assert_eq!(
            event.get("planned_max_output_tokens").cloned(),
            planned.map(|n| n.to_string())
        );
        let body: Value = request.body_json().unwrap();
        for field in ["max_tokens", "max_completion_tokens", "max_output_tokens"] {
            assert_eq!(
                event.get(&format!("wire_{field}")).cloned(),
                body.get(field)
                    .and_then(Value::as_u64)
                    .map(|n| n.to_string()),
                "{field}"
            );
        }
    }
}

#[tokio::test]
async fn reports_the_patched_limit_or_omission_on_each_protocol() {
    for (protocol, path, field, sse) in [
        (
            "chat_completions",
            "/chat/completions",
            "max_tokens",
            CHAT_SSE_OK,
        ),
        (
            "responses",
            "/responses",
            "max_output_tokens",
            RESPONSES_SSE_OK,
        ),
    ] {
        for (planned, patches, state) in [
            (
                Some(4096),
                json!([{"op":"set","path":format!("/{field}"),"value":512}]),
                "present",
            ),
            (
                Some(4096),
                json!([{"op":"remove","path":format!("/{field}")}]),
                "omitted",
            ),
            (None, json!([]), "omitted"),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(wiremock::matchers::path(path))
                .respond_with(ResponseTemplate::new(200).set_body_raw(sse, "text/event-stream"))
                .expect(1)
                .mount(&server)
                .await;
            let mut provider = OpenAIProvider::new("fixture").with_base_url(server.uri());
            if protocol == "responses" {
                provider = provider.with_responses_only_models(vec!["alias".into()]);
            }
            let provider = provider.with_request_overrides(Some(
                serde_json::from_value(json!({
                    "common": {"body_patch": patches}
                }))
                .unwrap(),
            ));
            let (events, _scope) = capture();
            let stream = provider
                .chat_stream(&[Message::user("hello")], &[], planned, "alias")
                .await
                .unwrap();
            assert_eq!(collect_tokens(stream).await, "hi");
            let requests = server.received_requests().await.unwrap();
            let body: Value = requests[0].body_json().unwrap();
            if state == "present" {
                assert_eq!(body[field], 512);
            } else {
                assert!(body.get(field).is_none());
            }
            assert_requests(&events, &requests, planned, state);
        }
    }
}

#[test]
fn ambiguous_or_malformed_limits_never_choose_a_winner() {
    for (body, state) in [
        (
            json!({"max_tokens": 9, "max_completion_tokens": 7}),
            "multiple",
        ),
        (json!({"max_output_tokens": "oops"}), "invalid"),
        (json!({"max_tokens": null}), "invalid"),
        (json!({"max_tokens": -1}), "invalid"),
        (json!({"max_tokens": 0}), "invalid"),
    ] {
        let (events, _scope) = capture();
        observe_output_limits("chat_completions", &body, None, "session", "test");
        let captured = events.captured.lock().unwrap();
        let event = &captured[0];
        assert_eq!(event["wire_limit_state"], format!("{state:?}"));
        if state == "multiple" {
            assert_eq!(event["wire_max_tokens"], "9");
            assert_eq!(event["wire_max_completion_tokens"], "7");
        }
        assert!(!event.contains_key("wire_max_output_tokens"));
    }
}
