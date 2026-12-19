use super::super::OpenAIProvider;
use crate::{LLMChunk, LLMProvider};
use bamboo_domain::Message;
use futures::StreamExt;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tracing::{span, Event, Metadata, Subscriber};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

type Fields = BTreeMap<String, String>;

#[derive(Clone, Default)]
struct CacheEvents(Arc<Mutex<Vec<Fields>>>);

impl Subscriber for CacheEvents {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "bamboo_llm::openai_cache"
    }

    fn event(&self, event: &Event<'_>) {
        let mut fields = Fields::new();
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                fields.insert(field.name().to_owned(), format!("{value:?}"));
            },
        );
        self.0.lock().unwrap().push(fields);
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

const CHAT: &str = "/v1/chat/completions";
const RESPONSES: &str = "/v1/responses";

async fn serve(server: &MockServer, endpoint: &str, events: &str) {
    Mock::given(method("POST"))
        .and(path(endpoint))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(events),
        )
        .expect(1)
        .mount(server)
        .await;
}

async fn observe(server: &MockServer, responses: bool) -> Vec<Fields> {
    let events = CacheEvents::default();
    let _scope = tracing::subscriber::set_default(events.clone());
    let mut provider = OpenAIProvider::new("fixture").with_base_url(format!("{}/v1", server.uri()));
    if responses {
        provider = provider.with_responses_only_models(vec!["alias".into()]);
    }
    let mut stream = provider
        .chat_stream(&[Message::user("hello")], &[], None, "alias")
        .await
        .unwrap();
    let mut done = 0;
    while let Some(chunk) = stream.next().await {
        if matches!(chunk.unwrap(), LLMChunk::Done) {
            done += 1;
        }
    }
    assert_eq!(done, 1);
    let captured = events.0.lock().unwrap().clone();
    captured
}

#[tokio::test]
async fn chat_observes_the_usage_trailer_after_finish_reason() {
    let server = MockServer::start().await;
    serve(&server, CHAT, concat!(
        "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":40,\"prompt_tokens_details\":{\"cached_tokens\":10}}}\n\n",
        "data: [DONE]\n\n"
    )).await;
    let samples = observe(&server, false).await;
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0]["protocol"], "\"chat_completions\"");
    assert_eq!(samples[0]["input_tokens"], "40");
    assert_eq!(samples[0]["cache_read_input_tokens"], "10");
    assert_eq!(samples[0]["cache_hit_rate"], "0.25");
}

#[tokio::test]
async fn fallback_reports_only_responses_and_does_not_add_writes_to_the_denominator() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(CHAT))
        .respond_with(ResponseTemplate::new(400).set_body_string("Use the /responses API"))
        .expect(1)
        .mount(&server)
        .await;
    serve(&server, RESPONSES, concat!(
        "event: response.completed\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",\"usage\":{\"input_tokens\":40,",
        "\"input_tokens_details\":{\"cached_tokens\":10,\"cache_write_tokens\":8}}}}\n\n"
    )).await;
    let samples = observe(&server, false).await;
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0]["protocol"], "\"responses\"");
    assert_eq!(samples[0]["input_tokens"], "40");
    assert_eq!(samples[0]["cache_hit_rate"], "0.25");
}

#[tokio::test]
async fn direct_responses_distinguishes_zero_from_absent_and_invalid_pairs() {
    for (input, cached, expected) in [
        (Some(40), Some(0), Some("0.0")),
        (Some(40), None, None),
        (None, Some(10), None),
        (Some(0), Some(0), None),
        (Some(40), Some(41), None),
    ] {
        let server = MockServer::start().await;
        let mut usage = serde_json::json!({});
        if let Some(count) = input {
            usage["input_tokens"] = count.into();
        }
        if let Some(count) = cached {
            usage["input_tokens_details"] = serde_json::json!({"cached_tokens":count});
        }
        let completed = serde_json::json!({"type":"response.completed","response":{"id":"resp_test","usage":usage}});
        serve(
            &server,
            RESPONSES,
            &format!("event: response.completed\ndata: {completed}\n\n"),
        )
        .await;
        let samples = observe(&server, true).await;
        assert_eq!(samples.len(), 1);
        let sample = &samples[0];
        assert_eq!(sample["protocol"], "\"responses\"");
        assert_eq!(
            sample.get("input_tokens"),
            input.map(|v| v.to_string()).as_ref()
        );
        assert_eq!(
            sample.get("cache_read_input_tokens"),
            cached.map(|v| v.to_string()).as_ref()
        );
        assert_eq!(sample.get("cache_hit_rate").map(String::as_str), expected);
    }
}

// A complete replacement can retract earlier values even when no legacy
// usage chunk follows it. Only a successful terminal event emits a sample.
#[tokio::test]
async fn replaced_and_interrupted_streams_do_not_publish_stale_counts() {
    use crate::{types::ProviderUsageReplacement, LLMError};

    let events = CacheEvents::default();
    let _scope = tracing::subscriber::set_default(events.clone());
    let measured = ProviderUsageReplacement {
        input_tokens: Some(40),
        cache_read_input_tokens: Some(10),
        ..Default::default()
    };
    for completed in [false, true] {
        let terminal = if completed {
            Ok(LLMChunk::Done)
        } else {
            Err(LLMError::Stream("interrupted".into()))
        };
        let stream = futures::stream::iter([
            Ok(LLMChunk::ProviderUsageReplace(measured)),
            Ok(LLMChunk::ProviderUsageReplace(Default::default())),
            terminal,
        ]);
        let chunks = super::observe(Box::pin(stream), "responses")
            .collect::<Vec<_>>()
            .await;
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[2].is_ok(), completed);
        let samples = events.0.lock().unwrap();
        assert_eq!(samples.len(), usize::from(completed));
        if let Some(sample) = samples.first() {
            assert!(!sample.contains_key("input_tokens"));
            assert!(!sample.contains_key("cache_read_input_tokens"));
            assert!(!sample.contains_key("cache_hit_rate"));
        }
    }
}
