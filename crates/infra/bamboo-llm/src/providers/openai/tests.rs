mod output_limits;
use super::*;
use crate::prompt_ir::{Segment, SegmentRole};
use crate::providers::common::openai_compat::parse_openai_compat_sse_data_strict;
use bamboo_config::{
    BodyPatch, BodyPatchOp, OpenAiWireProtocol, PatchValue, RequestOverridesConfig,
    RequestScopeOverride,
};
use bamboo_domain::Message;
use bamboo_domain::{
    FunctionSchema, ProviderFamily, ProviderProtocol, ProviderTranscriptAuthor,
    ProviderTranscriptItem, ProviderTranscriptOrigin, ToolSchema,
};

use futures::StreamExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const PREVIOUS_RESPONSE_NOT_FOUND_BODY: &str = r#"{"error":{"message":"Previous response with id 'resp_stale' not found.","type":"invalid_request_error","param":"previous_response_id","code":"previous_response_not_found"}}"#;

const RESPONSES_SSE_OK: &str = "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_new\"}}\n\n";
const CHAT_SSE_OK: &str =
    "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n";
const SESSION_CACHE_KEY: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

async fn explicit_wire_fixture_provider(
    base_url: String,
    mode: Option<&str>,
    patterns: Vec<&str>,
) -> std::sync::Arc<dyn LLMProvider> {
    let mut instance = json!({
        "provider_type": "openai",
        "base_url": base_url,
        "api_key": "local-fixture",
        "responses_only_models": patterns,
    });
    if let Some(mode) = mode {
        instance["openai_wire_protocol"] = json!(mode);
    }
    crate::provider_factory::create_provider_from_instance(
        &bamboo_config::Config::default(),
        &serde_json::from_value(instance).unwrap(),
        std::env::temp_dir(),
    )
    .await
    .unwrap()
}

fn footprint_schema(name: &str) -> ToolSchema {
    ToolSchema {
        schema_type: "function".to_string(),
        function: FunctionSchema {
            name: name.to_string(),
            description: format!("Use {name}"),
            parameters: json!({
                "type": "object",
                "properties": {"value": {"type": "string"}}
            }),
        },
    }
}

fn ir_with_openai_loaded_history() -> PromptIR {
    let mut session = bamboo_domain::Session::new("footprint-history", "gpt-5.6");
    let assistant = Message::assistant("", None);
    let anchor = assistant.id.clone();
    session.add_message(assistant.clone());
    let boundary = bamboo_domain::provider_transcript_boundary_sha256(
        Some("openai-footprint"),
        Some("openai"),
    )
    .unwrap();
    session
        .activate_provider_transcript_route(
            ProviderFamily::OpenAi,
            ProviderProtocol::OpenAiResponsesV1,
            &boundary,
        )
        .unwrap();
    let output = ProviderTranscriptItem::try_from_payload(
        ProviderFamily::OpenAi,
        ProviderProtocol::OpenAiResponsesV1,
        ProviderTranscriptOrigin::HostToolSearch,
        ProviderTranscriptAuthor::ToolResult,
        json!({
            "type":"tool_search_output","execution":"client","call_id":"search_1",
            "status":"completed","tools":[{
                "type":"function","name":"Glob","description":"Find files",
                "parameters":{"type":"object"},"strict":false,"defer_loading":true
            }]
        }),
    )
    .unwrap();
    session
        .append_provider_transcript_group(&anchor, None, vec![output])
        .unwrap();
    let additional = ProviderTranscriptItem::try_from_payload(
        ProviderFamily::OpenAi,
        ProviderProtocol::OpenAiResponsesV1,
        ProviderTranscriptOrigin::DeveloperContext,
        ProviderTranscriptAuthor::Host,
        json!({
            "type":"additional_tools","role":"developer","tools":[{
                "type":"function","name":"extra_tool","description":"Extra",
                "parameters":{"type":"object"},"strict":false
            }]
        }),
    )
    .unwrap();
    session
        .append_provider_transcript_group(&anchor, None, vec![additional])
        .unwrap();

    PromptIR {
        segments: vec![Segment::new(SegmentRole::Conversation, vec![assistant])],
        provider_transcript_groups: session.provider_transcript.groups().to_vec(),
        ..PromptIR::default()
    }
}

fn load_skill_tool() -> ToolSchema {
    ToolSchema {
        schema_type: "function".to_string(),
        function: FunctionSchema {
            name: "load_skill".to_string(),
            description: "Load one skill".to_string(),
            parameters: serde_json::json!({"type": "object"}),
        },
    }
}

fn require_load_skill_options() -> LLMRequestOptions {
    LLMRequestOptions {
        required_tool: Some("load_skill".to_string()),
        parallel_tool_calls: Some(false),
        reasoning_effort: Some(bamboo_domain::ReasoningEffort::High),
        ..Default::default()
    }
}

/// Emulates the real OpenAI contract: a request chaining a stale (or never
/// stored) `previous_response_id` fails with 400
/// `previous_response_not_found`; a request without it streams normally.
struct PreviousResponseNotFoundResponder;

impl Respond for PreviousResponseNotFoundResponder {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let body: serde_json::Value =
            serde_json::from_slice(&request.body).expect("JSON request body");
        if body.get("previous_response_id").is_some() {
            ResponseTemplate::new(400).set_body_string(PREVIOUS_RESPONSE_NOT_FOUND_BODY)
        } else {
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(RESPONSES_SSE_OK)
        }
    }
}

fn responses_provider(server: &MockServer) -> OpenAIProvider {
    OpenAIProvider::new("test-key")
        .with_base_url(server.uri())
        .with_responses_only_models(vec!["gpt-5*".to_string()])
}

fn planned_agent_loop_options() -> LLMRequestOptions {
    LLMRequestOptions {
        session_id: Some("raw-session-must-not-reach-wire".to_string()),
        request_purpose: Some("agent_loop".to_string()),
        responses: Some(ResponsesRequestOptions {
            prompt_cache_key: Some(SESSION_CACHE_KEY.to_string()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn prompt_cache_key_override(patch: BodyPatch) -> RequestOverridesConfig {
    RequestOverridesConfig {
        common: RequestScopeOverride {
            headers: Default::default(),
            body_patch: vec![patch],
        },
        endpoints: Default::default(),
        rules: Vec::new(),
    }
}

fn options_with_previous_response_id(id: Option<&str>) -> LLMRequestOptions {
    LLMRequestOptions {
        responses: Some(ResponsesRequestOptions {
            previous_response_id: id.map(str::to_string),
            store: Some(false),
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn collect_tokens(mut stream: LLMStream) -> String {
    let mut text = String::new();
    while let Some(chunk) = stream.next().await {
        match chunk.expect("stream chunk") {
            LLMChunk::Token(token) => text.push_str(&token),
            LLMChunk::Done => break,
            _ => {}
        }
    }
    text
}

#[tokio::test]
async fn chat_reasoning_uses_the_first_nonempty_field_once_per_delta() {
    use futures::TryStreamExt;
    use serde_json::json;

    for (delta, expected) in [
        (json!({"reasoning_content":"","reasoning":"x"}), Some("x")),
        (json!({"reasoning_content":null,"reasoning":"x"}), Some("x")),
        (json!({"reasoning":"x"}), Some("x")),
        (json!({"reasoning_content":"y","reasoning":"x"}), Some("y")),
        (json!({"reasoning_content":" ","reasoning":"x"}), Some(" ")),
        (json!({"reasoning_content":"","reasoning":""}), None),
        (
            json!({"reasoning_content":"","reasoning":"x","content":"answer"}),
            None,
        ),
    ] {
        let frame = json!({"choices":[{"delta":delta}]});
        let response = http::Response::builder()
            .header("content-type", "text/event-stream")
            .body(format!("data: {frame}\n\ndata: [DONE]\n\n"))
            .unwrap();
        let chunks = super::stream::chat(response.into(), "test-model", None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let content = delta["content"].as_str().unwrap_or_default();
        assert_eq!(
            chunks
                .iter()
                .filter(|chunk| chunk.is_semantic_progress())
                .count(),
            usize::from(expected.is_some() || !content.is_empty()),
            "{delta}"
        );
        match (expected, chunks.as_slice()) {
            (Some(value), [LLMChunk::ReasoningToken(token), LLMChunk::Done]) => {
                assert_eq!(token, value)
            }
            (None, [LLMChunk::Token(token), LLMChunk::Done]) => assert_eq!(token, content),
            _ => panic!("unexpected chunks for {delta}: {chunks:?}"),
        }
    }
}

#[tokio::test]
async fn chat_reasoning_fallback_precedes_the_answer_across_sse_fragments() {
    use futures::TryStreamExt;

    let fragments = [
        r#"data: {"choices":[{"delta":{"reasoning_content":"","reason"#,
        "ing\":\"x\"}}]}\r\n\r",
        "\ndata: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n",
    ];
    let body = futures::stream::iter(fragments.into_iter().map(Ok::<_, std::io::Error>));
    let response = http::Response::builder()
        .header("content-type", "text/event-stream")
        .body(reqwest::Body::wrap_stream(body))
        .unwrap();
    let mut chunks = super::stream::chat(response.into(), "test-model", None)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    chunks.retain(|chunk| !matches!(chunk, LLMChunk::TransportActivity));
    assert!(
        matches!(
            chunks.as_slice(),
            [LLMChunk::ReasoningToken(reasoning), LLMChunk::Token(answer), LLMChunk::Done]
                if reasoning == "x" && answer == "answer"
        ),
        "{chunks:?}"
    );
}

mod cache;
mod capability;
mod provider;
mod recovery;
mod requests;
mod routing;
