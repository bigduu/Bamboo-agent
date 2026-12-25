use crate::prompt_ir::{PromptIR, Segment, SegmentRole};
use bamboo_domain::{FunctionSchema, Message, ToolSchema};
use serde_json::{json, Value};

pub(super) const TEST_PROVIDER_BOUNDARY: &str =
    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

pub(super) fn tool_schema(name: &str) -> ToolSchema {
    ToolSchema {
        schema_type: "function".to_string(),
        function: FunctionSchema {
            name: name.to_string(),
            description: format!("{name} description"),
            parameters: json!({"type":"object"}),
        },
    }
}

pub(super) fn native_item(
    author: bamboo_domain::ProviderTranscriptAuthor,
    payload: Value,
) -> bamboo_domain::ProviderTranscriptItem {
    bamboo_domain::ProviderTranscriptItem::try_from_payload(
        bamboo_domain::ProviderFamily::Anthropic,
        bamboo_domain::ProviderProtocol::AnthropicMessages2023_06_01,
        bamboo_domain::ProviderTranscriptOrigin::Provider,
        author,
        payload,
    )
    .unwrap()
}

pub(super) fn discovery_items() -> Vec<bamboo_domain::ProviderTranscriptItem> {
    vec![
        native_item(
            bamboo_domain::ProviderTranscriptAuthor::Model,
            json!({
                "type":"server_tool_use","id":"srv_1",
                "name":"tool_search_tool_regex","input":{"pattern":"weather"}
            }),
        ),
        native_item(
            bamboo_domain::ProviderTranscriptAuthor::ToolResult,
            json!({
                "type":"tool_search_tool_result","tool_use_id":"srv_1",
                "content":{"type":"tool_search_tool_search_result","tool_references":[
                    {"type":"tool_reference","tool_name":"get_weather"}
                ]}
            }),
        ),
        native_item(
            bamboo_domain::ProviderTranscriptAuthor::Model,
            json!({
                "type":"tool_use","id":"tool_1","name":"get_weather","input":{}
            }),
        ),
    ]
}

pub(super) fn host_reference_item(
    tool_use_id: &str,
    references: &[&str],
) -> bamboo_domain::ProviderTranscriptItem {
    bamboo_domain::ProviderTranscriptItem::try_from_payload(
        bamboo_domain::ProviderFamily::Anthropic,
        bamboo_domain::ProviderProtocol::AnthropicMessages2023_06_01,
        bamboo_domain::ProviderTranscriptOrigin::HostToolSearch,
        bamboo_domain::ProviderTranscriptAuthor::ToolResult,
        json!({
            "type":"tool_result",
            "tool_use_id":tool_use_id,
            "is_error":false,
            "content":references.iter().map(|name| {
                json!({"type":"tool_reference","tool_name":name})
            }).collect::<Vec<_>>()
        }),
    )
    .unwrap()
}

pub(super) fn anthropic_ir_with_reference_groups(groups: &[(&str, &[&str])]) -> PromptIR {
    let mut session = bamboo_domain::Session::new("footprint-references", "claude");
    activate_native_route(&mut session);
    for (tool_use_id, references) in groups {
        let result = Message::tool_result(*tool_use_id, "normalized reference result");
        let anchor = result.id.clone();
        session.add_message(result);
        session
            .append_provider_transcript_group(
                &anchor,
                None,
                vec![host_reference_item(tool_use_id, references)],
            )
            .unwrap();
    }
    PromptIR {
        segments: vec![Segment::new(
            SegmentRole::Conversation,
            session.messages.clone(),
        )],
        provider_transcript_groups: session.provider_transcript.groups().to_vec(),
        ..PromptIR::default()
    }
}

pub(super) fn activate_native_route(session: &mut bamboo_domain::Session) {
    session
        .activate_provider_transcript_route(
            bamboo_domain::ProviderFamily::Anthropic,
            bamboo_domain::ProviderProtocol::AnthropicMessages2023_06_01,
            TEST_PROVIDER_BOUNDARY,
        )
        .unwrap();
}

pub(super) fn replayable_native_groups(
    session: &bamboo_domain::Session,
) -> Vec<bamboo_domain::ProviderTranscriptGroup> {
    session
        .provider_transcript
        .replayable_groups(
            bamboo_domain::ProviderFamily::Anthropic,
            bamboo_domain::ProviderProtocol::AnthropicMessages2023_06_01,
            TEST_PROVIDER_BOUNDARY,
        )
        .into_iter()
        .cloned()
        .collect()
}

pub(super) fn parse_native_events(events: &[(&str, Value)]) -> Vec<super::LLMChunk> {
    let mut state = super::AnthropicStreamState::default();
    events
        .iter()
        .flat_map(|(event, payload)| {
            super::sse::parse_anthropic_sse_event_multi(&mut state, event, &payload.to_string())
                .unwrap()
        })
        .collect()
}

pub(super) fn valid_discovery_events_from(first_index: usize) -> Vec<(&'static str, Value)> {
    vec![
        (
            "content_block_start",
            json!({"index":first_index,"content_block":{"type":"server_tool_use","id":"srv_1","name":"tool_search_tool_regex","input":{}}}),
        ),
        (
            "content_block_delta",
            json!({"index":first_index,"delta":{"type":"input_json_delta","partial_json":"{\"pattern\":\"weather\"}"}}),
        ),
        ("content_block_stop", json!({"index":first_index})),
        (
            "content_block_start",
            json!({"index":first_index + 1,"content_block":{"type":"tool_search_tool_result","tool_use_id":"srv_1","content":{"type":"tool_search_tool_search_result","tool_references":[{"type":"tool_reference","tool_name":"get_weather"}]}}}),
        ),
        ("content_block_stop", json!({"index":first_index + 1})),
        (
            "content_block_start",
            json!({"index":first_index + 2,"content_block":{"type":"tool_use","id":"tool_1","name":"get_weather","input":{}}}),
        ),
        ("content_block_stop", json!({"index":first_index + 2})),
        ("message_stop", json!({"type":"message_stop"})),
    ]
}

pub(super) fn valid_discovery_events() -> Vec<(&'static str, Value)> {
    valid_discovery_events_from(0)
}

pub(super) fn json_object_with_exact_bytes(target_bytes: usize) -> String {
    const PREFIX: &str = "{\"value\":\"";
    const SUFFIX: &str = "\"}";
    assert!(target_bytes >= PREFIX.len() + SUFFIX.len());
    let value = format!(
        "{PREFIX}{}{SUFFIX}",
        "x".repeat(target_bytes - PREFIX.len() - SUFFIX.len())
    );
    assert_eq!(value.len(), target_bytes);
    value
}

pub(super) fn redacted_thinking_block_with_exact_bytes(target_bytes: usize) -> Value {
    let empty = json!({"type":"redacted_thinking","data":""});
    let overhead = serde_json::to_vec(&empty).unwrap().len();
    assert!(target_bytes >= overhead);
    let block = json!({
        "type":"redacted_thinking",
        "data":"x".repeat(target_bytes - overhead),
    });
    assert_eq!(serde_json::to_vec(&block).unwrap().len(), target_bytes);
    block
}

#[derive(Clone, Default)]
pub(super) struct EventCapture {
    pub(super) events: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

pub(super) static EVENT_CAPTURE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

impl tracing::Subscriber for EventCapture {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _attributes: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Visitor(String);

        impl tracing::field::Visit for Visitor {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write as _;
                let _ = write!(&mut self.0, "{}={value:?};", field.name());
            }
        }

        let mut visitor = Visitor(String::new());
        event.record(&mut visitor);
        self.events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(visitor.0);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}
