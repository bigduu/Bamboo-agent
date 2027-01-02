use std::time::Duration;

use futures::{stream, StreamExt};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TryRecvError;
use tokio_util::sync::CancellationToken;

use bamboo_agent_core::tools::ToolCall;
use bamboo_agent_core::{AgentError, AgentEvent, StreamTimeoutPhase};
use bamboo_config::StreamTimeoutConfig;
use bamboo_llm::provider::LLMError;
use bamboo_llm::providers::common::openai_compat::parse_openai_compat_sse_data_strict;
use bamboo_llm::providers::common::openai_responses::ResponsesSseParser;
use bamboo_llm::providers::common::sse::llm_stream_from_sse_multi_requiring_done;
use bamboo_llm::{LLMChunk, LLMStream};

use super::consume::consume_llm_stream_internal;
use super::{
    await_stream_bootstrap, consume_llm_stream, consume_llm_stream_silent, ProviderUsageSnapshot,
    StreamTimeoutContext,
};

fn build_stream(items: Vec<bamboo_llm::provider::Result<LLMChunk>>) -> LLMStream {
    Box::pin(stream::iter(items))
}

#[tokio::test(start_paused = true)]
async fn headless_stream_disconnect_bounds_staging_and_reports_activity_without_text() {
    for overflow in [false, true] {
        let prefix = "推".repeat(256 * 1024 / 3);
        let suffix = if overflow { "ab" } else { "a" };
        let items = [
            (0, Ok(LLMChunk::ReasoningToken(prefix.clone()))),
            (1, Ok(LLMChunk::ReasoningToken(String::new()))),
            (4, Ok(LLMChunk::ReasoningToken(suffix.into()))),
            (0, Err(LLMError::Stream("unexpected EOF".into()))),
        ];
        let stream = stream::iter(items).then(|(secs, item)| async move {
            tokio::time::sleep(Duration::from_secs(secs)).await;
            item
        });
        let (tx, mut rx) = mpsc::channel(64);
        let mut context = timeout_context(30, 30, 30);
        context.stage_initial_reasoning = true;
        let failure = super::consume_llm_stream_for_round(
            Box::pin(stream),
            Some(&tx),
            &CancellationToken::new(),
            "staging",
            &context,
            None,
            None,
        )
        .await
        .err()
        .unwrap();
        assert_eq!(
            failure.partial_output.private_stream_retry,
            if overflow {
                Err("staging_limit")
            } else {
                Ok(())
            }
        );
        let mut pulses = 0;
        let mut delivered = String::new();
        while let Ok(event) = rx.try_recv() {
            if let AgentEvent::ReasoningToken { content } = event {
                if content.is_empty() {
                    pulses += 1;
                }
                assert!(content.len() <= 8192);
                delivered.push_str(&content);
            }
        }
        assert_eq!(pulses, if overflow { 1 } else { 2 });
        if overflow {
            assert_eq!(delivered, prefix + suffix);
        } else {
            assert!(delivered.is_empty());
        }
    }
}

fn timeout_context(
    transport_secs: u64,
    first_semantic_secs: u64,
    semantic_secs: u64,
) -> StreamTimeoutContext {
    StreamTimeoutContext::new(
        StreamTimeoutConfig {
            transport_idle_timeout_secs: transport_secs,
            first_semantic_timeout_secs: first_semantic_secs,
            semantic_idle_timeout_secs: semantic_secs,
        },
        Some("test-provider"),
        Some("test-model"),
    )
    .allow_turn_retry_before_semantic_output()
}

#[derive(Clone, Default)]
struct FinalizerWarnings {
    events: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

#[derive(Default)]
struct WarningFields(String);

impl tracing::field::Visit for WarningFields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!("{}={value:?} ", field.name()));
    }
}

impl tracing::Subscriber for FinalizerWarnings {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _attributes: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() == tracing::Level::WARN {
            let mut fields = WarningFields::default();
            event.record(&mut fields);
            self.events.lock().unwrap().push(fields.0);
        }
    }
    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

#[tokio::test(flavor = "current_thread")]
async fn finalized_browser_arguments_hide_private_invalid_json_in_logs() {
    let private_args = r#"{"code":"private-page-source","expected_url":"https://example.test/?token=private-query""#;
    for name in [
        "browser_eval",
        "default::browser_eval",
        "browser",
        "default::browser",
    ] {
        let stream = build_stream(vec![
            Ok(LLMChunk::ToolCalls(vec![ToolCall::function(
                "call_private",
                name.to_string(),
                private_args.to_string(),
            )])),
            Ok(LLMChunk::Done),
        ]);
        let (event_tx, _) = mpsc::channel::<AgentEvent>(8);
        let warnings = FinalizerWarnings::default();
        let recorded = warnings.events.clone();
        let output = {
            let _guard = tracing::subscriber::set_default(warnings);
            consume_llm_stream(
                stream,
                &event_tx,
                &CancellationToken::new(),
                "private-finalizer-test",
            )
            .await
            .unwrap()
        };
        assert_eq!(output.tool_calls[0].function.arguments, private_args);
        let text = recorded.lock().unwrap().join("\n");
        assert!(
            text.contains("args_preview=") && text.contains("[redacted]"),
            "{name}: {text}"
        );
        assert!(!text.contains("private-page-source"), "{name}: {text}");
        assert!(!text.contains("private-query"), "{name}: {text}");
    }
}

async fn finalized_tool_warnings(name: &str, arguments: &str) -> Vec<String> {
    let stream = build_stream(vec![
        Ok(LLMChunk::ToolCalls(vec![ToolCall::function(
            "call_stream_preview",
            name.to_string(),
            arguments.to_string(),
        )])),
        Ok(LLMChunk::Done),
    ]);
    let (event_tx, _event_rx) = mpsc::channel::<AgentEvent>(8);
    let warnings = FinalizerWarnings::default();
    let recorded = warnings.events.clone();
    let output = {
        let _guard = tracing::subscriber::set_default(warnings);
        consume_llm_stream(
            stream,
            &event_tx,
            &CancellationToken::new(),
            "stream-preview-test",
        )
        .await
        .expect("argument diagnostics must not reject the stream")
    };
    assert_eq!(output.tool_calls.len(), 1);
    let call = &output.tool_calls[0];
    assert_eq!(call.id, "call_stream_preview");
    assert_eq!(call.tool_type, "function");
    assert_eq!(call.function.name, name);
    assert_eq!(call.function.arguments, arguments);
    let events = recorded.lock().unwrap().clone();
    events
}

#[tokio::test(flavor = "current_thread")]
async fn finalized_shared_brief_warnings_hide_private_values_before_argument_repair() {
    let truncated = r#"{"shared_brief":{"title":"sensitive-title","text":"sensitive-body"#;
    for name in [
        "SubAgent",
        "default::SubAgent",
        "team_agent",
        "host::sub_session_manager",
        "read_assignment_brief",
    ] {
        let warnings = finalized_tool_warnings(name, truncated).await;
        assert_eq!(warnings.len(), 1, "{name}");
        assert!(warnings[0].contains("call_stream_preview"));
        assert!(
            warnings[0].contains("args_preview=\"[redacted]\""),
            "{name}"
        );
        assert!(!warnings[0].contains("sensitive-"));
    }
    let ordinary = finalized_tool_warnings("mcp__fixture__SubAgent", truncated).await;
    assert_eq!(ordinary.len(), 1);
    assert!(ordinary[0].contains("sensitive-body"));
}

#[tokio::test(flavor = "current_thread")]
async fn finalized_peer_arguments_hide_private_invalid_json_in_logs() {
    for arguments in [
        r#"{"action":"send","target_session_id":"peer-route-sentinel","operation_id":"peer-op-sentinel","message":"peer-body-sentinel"#,
        r#"{"action":"reply","reply_to":"peer-route-sentinel","operation_id":"peer-op-sentinel","message":"peer-body-sentinel"#,
    ] {
        assert!(serde_json::from_str::<serde_json::Value>(arguments).is_err());
        assert!(arguments.chars().count() < 180);
        for name in [
            "session_message",
            "SESSION_MESSAGE",
            "default::session_message",
            " namespace::SESSION_MESSAGE ",
        ] {
            let warnings = finalized_tool_warnings(name, arguments).await;
            assert_eq!(warnings.len(), 1, "{name}: {warnings:?}");
            let warning = &warnings[0];
            assert!(warning.contains("Finalized tool call has invalid JSON arguments"));
            assert!(warning.contains("call_stream_preview"));
            assert!(warning.contains(&format!("args_len={}", arguments.len())));
            // Keep the diagnostic while excluding every private argument field.
            // This assertion fails on the unmodified finalizer.
            for sentinel in [
                "peer-body-sentinel",
                "peer-route-sentinel",
                "peer-op-sentinel",
            ] {
                assert!(!warning.contains(sentinel), "{name}: {warning}");
            }
            assert!(warning.contains("args_preview=\"[redacted]\""));
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn finalized_valid_peer_arguments_preserve_output_without_invalid_json_warning() {
    for arguments in [
        r#"{"action":"send","target_session_id":"peer-route-sentinel","operation_id":"peer-op-sentinel","message":"peer-body-sentinel"}"#,
        r#"{"action":"reply","reply_to":"peer-route-sentinel","operation_id":"peer-op-sentinel","message":"peer-body-sentinel"}"#,
    ] {
        assert!(serde_json::from_str::<serde_json::Value>(arguments).is_ok());
        for name in ["session_message", "default::SESSION_MESSAGE"] {
            let warnings = finalized_tool_warnings(name, arguments).await;
            assert!(warnings.is_empty(), "{name}: {warnings:?}");
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn repeated_malformed_arguments_warn_once_per_call_and_input() {
    let first = r#"{"text":"first fragment"#;
    let changed = r#"{"text":"changed fragment"#;
    let tool = "fixture_stream_retry";

    assert_eq!(finalized_tool_warnings(tool, first).await.len(), 1);
    assert!(finalized_tool_warnings(tool, first).await.is_empty());
    assert_eq!(finalized_tool_warnings(tool, changed).await.len(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn finalized_ordinary_arguments_keep_bounded_unicode_and_escaped_preview() {
    let prefix = "界".repeat(178);
    let arguments = format!("{prefix}\n\rtail-only-sentinel");
    let expected = format!("args_preview=\"{prefix}\\n\\r...\"");
    // An MCP name that merely ends in the peer tool's name stays distinct.
    for name in ["Bash", "mcp__peer__session_message"] {
        let warnings = finalized_tool_warnings(name, &arguments).await;
        assert_eq!(warnings.len(), 1, "{name}: {warnings:?}");
        let warning = &warnings[0];
        assert!(warning.contains(&expected), "{name}: {warning}");
        assert!(!warning.contains("tail-only-sentinel"), "{name}: {warning}");
        assert!(!warning.contains("[redacted]"), "{name}: {warning}");
        assert!(!warning.contains('\n') && !warning.contains('\r'));

        let warnings = finalized_tool_warnings(name, "ordinary\n\rtail").await;
        assert_eq!(warnings.len(), 1, "{name}: {warnings:?}");
        assert!(warnings[0].contains("args_preview=\"ordinary\\n\\rtail\""));
    }
}

#[tokio::test]
async fn consume_llm_stream_accumulates_tokens_and_tool_calls() {
    let stream = build_stream(vec![
        Ok(LLMChunk::ResponseId("resp_123".to_string())),
        Ok(LLMChunk::ReasoningToken("thinking".to_string())),
        Ok(LLMChunk::Token("hi".to_string())),
        Ok(LLMChunk::ToolCalls(vec![ToolCall::function(
            "call_1",
            "test_tool",
            "{",
        )])),
        Ok(LLMChunk::ToolCalls(vec![ToolCall::function(
            "call_1",
            String::new(),
            "}",
        )])),
        Ok(LLMChunk::Done),
    ]);

    let (event_tx, mut event_rx) = mpsc::channel::<AgentEvent>(8);
    let output = consume_llm_stream(stream, &event_tx, &CancellationToken::new(), "session-1")
        .await
        .expect("stream should succeed");

    assert_eq!(output.response_id.as_deref(), Some("resp_123"));
    assert_eq!(output.content, "hi");
    assert_eq!(output.reasoning_content, "thinking");
    assert_eq!(output.token_count, 2);
    assert_eq!(output.tool_calls.len(), 1);
    assert_eq!(output.tool_calls[0].function.name, "test_tool");
    assert_eq!(output.tool_calls[0].function.arguments, "{}");

    let reasoning_event = event_rx.recv().await.expect("missing reasoning event");
    assert!(matches!(reasoning_event, AgentEvent::ReasoningToken { .. }));

    let start_event = event_rx
        .recv()
        .await
        .expect("missing visible-message start");
    let identity = output
        .visible_message
        .as_ref()
        .expect("visible token must create a stable identity");
    assert!(matches!(
        start_event,
        AgentEvent::VisibleMessageStart {
            message_id,
            created_at,
        } if message_id == identity.message_id && created_at == identity.created_at
    ));

    let token_event = event_rx.recv().await.expect("missing token event");
    assert!(matches!(token_event, AgentEvent::Token { content } if content == "hi"));
    assert!(matches!(event_rx.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn visible_message_start_is_emitted_once_before_multiple_tokens() {
    let stream = build_stream(vec![
        Ok(LLMChunk::Token("hello".to_string())),
        Ok(LLMChunk::Token(" world".to_string())),
        Ok(LLMChunk::Done),
    ]);
    let (event_tx, mut event_rx) = mpsc::channel::<AgentEvent>(8);

    let output = consume_llm_stream(
        stream,
        &event_tx,
        &CancellationToken::new(),
        "session-visible-identity",
    )
    .await
    .unwrap();

    assert_eq!(output.content, "hello world");
    assert!(output.visible_message.is_some());
    assert!(matches!(
        event_rx.recv().await,
        Some(AgentEvent::VisibleMessageStart { .. })
    ));
    assert!(matches!(
        event_rx.recv().await,
        Some(AgentEvent::Token { content }) if content == "hello"
    ));
    assert!(matches!(
        event_rx.recv().await,
        Some(AgentEvent::Token { content }) if content == " world"
    ));
    assert!(matches!(event_rx.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn reasoning_only_stream_has_no_visible_message_identity() {
    let stream = build_stream(vec![
        Ok(LLMChunk::ReasoningToken("private".to_string())),
        Ok(LLMChunk::Done),
    ]);
    let (event_tx, mut event_rx) = mpsc::channel::<AgentEvent>(8);

    let output = consume_llm_stream(
        stream,
        &event_tx,
        &CancellationToken::new(),
        "session-reasoning-only",
    )
    .await
    .unwrap();

    assert!(output.visible_message.is_none());
    assert!(matches!(
        event_rx.recv().await,
        Some(AgentEvent::ReasoningToken { content }) if content == "private"
    ));
    assert!(matches!(event_rx.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn provider_native_sideband_is_accumulated_without_emitting_ui_events() {
    let item = bamboo_domain::ProviderTranscriptItem::try_from_payload(
        bamboo_domain::ProviderFamily::OpenAi,
        bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
        bamboo_domain::ProviderTranscriptOrigin::Provider,
        bamboo_domain::ProviderTranscriptAuthor::Model,
        serde_json::json!({
            "type":"tool_search_call","id":"tsc_stream_search_1","execution":"client","call_id":"search_1",
            "status":"completed","arguments":{"query":"orders"}
        }),
    )
    .unwrap();
    let stream = build_stream(vec![
        Ok(LLMChunk::ProviderTranscriptItem(item.clone())),
        Ok(LLMChunk::Token("visible".to_string())),
        Ok(LLMChunk::Done),
    ]);
    let (event_tx, mut event_rx) = mpsc::channel::<AgentEvent>(8);

    let output = consume_llm_stream(
        stream,
        &event_tx,
        &CancellationToken::new(),
        "session-native-sideband",
    )
    .await
    .unwrap();

    assert_eq!(output.provider_transcript_items, vec![item]);
    assert_eq!(output.content, "visible");
    let identity = output.visible_message.expect("visible identity");
    assert!(matches!(
        event_rx.recv().await,
        Some(AgentEvent::VisibleMessageStart { message_id, created_at })
            if message_id == identity.message_id && created_at == identity.created_at
    ));
    assert!(matches!(
        event_rx.recv().await,
        Some(AgentEvent::Token { content }) if content == "visible"
    ));
    assert!(matches!(event_rx.try_recv(), Err(TryRecvError::Empty)));
}

/// #520: a provider-minted reasoning signature is surfaced on the output so
/// the persisted assistant message can replay a SIGNED thinking block.
#[tokio::test]
async fn consume_llm_stream_captures_reasoning_signature() {
    let stream = build_stream(vec![
        Ok(LLMChunk::ReasoningToken("thinking".to_string())),
        Ok(LLMChunk::ReasoningSignature("sig_abc".to_string())),
        Ok(LLMChunk::Token("hi".to_string())),
        Ok(LLMChunk::Done),
    ]);

    let (event_tx, _event_rx) = mpsc::channel::<AgentEvent>(8);
    let output = consume_llm_stream(stream, &event_tx, &CancellationToken::new(), "session-sig")
        .await
        .expect("stream should succeed");

    assert_eq!(output.reasoning_content, "thinking");
    assert_eq!(output.reasoning_signature.as_deref(), Some("sig_abc"));
}

/// #520: the empty-string marker permanently invalidates the signature for
/// the stream (multi-block/redacted turns), even if another one follows.
#[tokio::test]
async fn consume_llm_stream_honors_signature_invalidation_marker() {
    let stream = build_stream(vec![
        Ok(LLMChunk::ReasoningSignature("sig_first".to_string())),
        Ok(LLMChunk::ReasoningSignature(String::new())),
        Ok(LLMChunk::ReasoningSignature("sig_late".to_string())),
        Ok(LLMChunk::Done),
    ]);

    let (event_tx, _event_rx) = mpsc::channel::<AgentEvent>(8);
    let output = consume_llm_stream(
        stream,
        &event_tx,
        &CancellationToken::new(),
        "session-sig-invalid",
    )
    .await
    .expect("stream should succeed");

    assert_eq!(
        output.reasoning_signature, None,
        "invalidation is permanent for the stream"
    );
}

#[tokio::test]
async fn consume_llm_stream_silent_does_not_emit_events() {
    let stream = build_stream(vec![
        Ok(LLMChunk::Token("hello".to_string())),
        Ok(LLMChunk::Done),
    ]);

    let output = consume_llm_stream_silent(stream, &CancellationToken::new(), "session-2")
        .await
        .expect("silent stream should succeed");

    assert!(output.response_id.is_none());
    assert_eq!(output.content, "hello");
    assert!(output.reasoning_content.is_empty());
    assert_eq!(output.token_count, 5);
    assert!(output.tool_calls.is_empty());
}

#[tokio::test]
async fn consume_llm_stream_records_provider_usage_snapshots_without_double_counting() {
    let usage = LLMChunk::ProviderUsage {
        input_tokens: Some(101),
        output_tokens: Some(37),
        total_tokens: Some(138),
        reasoning_tokens: Some(11),
        cache_creation_input_tokens: Some(0),
        cache_read_input_tokens: Some(29),
        cache_write_input_tokens: Some(64),
    };
    let stream = build_stream(vec![
        Ok(usage.clone()),
        // Repeated cumulative snapshots are idempotent, not additive.
        Ok(usage),
        // Omitted fields must not invent or erase authoritative totals.
        Ok(LLMChunk::ProviderUsage {
            input_tokens: None,
            output_tokens: None,
            total_tokens: None,
            reasoning_tokens: None,
            cache_creation_input_tokens: None,
            cache_read_input_tokens: None,
            cache_write_input_tokens: None,
        }),
        Ok(LLMChunk::Done),
    ]);

    let output =
        consume_llm_stream_silent(stream, &CancellationToken::new(), "session-provider-usage")
            .await
            .expect("stream should succeed");

    assert_eq!(output.input_tokens, 72);
    assert_eq!(output.output_tokens, 37);
    assert_eq!(output.thinking_tokens, 11);
    assert_eq!(output.cache_creation_input_tokens, 0);
    assert_eq!(output.cache_read_input_tokens, 29);
    assert_eq!(
        output.provider_usage,
        Some(ProviderUsageSnapshot {
            input_tokens: Some(101),
            output_tokens: Some(37),
            total_tokens: Some(138),
            reasoning_tokens: Some(11),
            cache_creation_input_tokens: Some(0),
            cache_read_input_tokens: Some(29),
            cache_write_input_tokens: Some(64),
        })
    );
}

#[tokio::test]
async fn replacement_clears_previous_flat_values_when_components_become_unknown() {
    use bamboo_llm::types::ProviderUsageReplacement;

    let output = consume_llm_stream_silent(
        build_stream(vec![
            Ok(LLMChunk::ProviderUsageReplace(ProviderUsageReplacement {
                input_tokens: Some(100),
                output_tokens: Some(23),
                reasoning_tokens: Some(3),
                cache_read_input_tokens: Some(25),
                ..Default::default()
            })),
            Ok(LLMChunk::ProviderUsageReplace(ProviderUsageReplacement {
                reasoning_tokens: Some(3),
                cache_read_input_tokens: Some(25),
                ..Default::default()
            })),
            Ok(LLMChunk::Done),
        ]),
        &CancellationToken::new(),
        "session-provider-replacement",
    )
    .await
    .expect("replacement snapshot");
    assert_eq!(output.provider_usage.unwrap().input_tokens, None);
    assert_eq!(output.provider_usage.unwrap().output_tokens, None);
    assert_eq!(output.input_tokens, 0);
    assert_eq!(output.output_tokens, 0);
    assert_eq!(output.cache_read_input_tokens, 25);
}

#[tokio::test]
async fn provider_usage_snapshot_distinguishes_omitted_from_zero_for_every_field() {
    let omitted = consume_llm_stream_silent(
        build_stream(vec![
            Ok(LLMChunk::ProviderUsage {
                input_tokens: None,
                output_tokens: None,
                total_tokens: None,
                reasoning_tokens: None,
                cache_creation_input_tokens: None,
                cache_read_input_tokens: None,
                cache_write_input_tokens: None,
            }),
            Ok(LLMChunk::Done),
        ]),
        &CancellationToken::new(),
        "session-provider-usage-omitted",
    )
    .await
    .expect("omitted snapshot");
    assert_eq!(
        omitted.provider_usage,
        Some(ProviderUsageSnapshot::default())
    );

    let explicit_zero = consume_llm_stream_silent(
        build_stream(vec![
            Ok(LLMChunk::ProviderUsage {
                input_tokens: Some(9),
                output_tokens: Some(9),
                total_tokens: Some(18),
                reasoning_tokens: Some(9),
                cache_creation_input_tokens: Some(9),
                cache_read_input_tokens: Some(9),
                cache_write_input_tokens: Some(9),
            }),
            Ok(LLMChunk::ProviderUsage {
                input_tokens: Some(0),
                output_tokens: Some(0),
                total_tokens: Some(0),
                reasoning_tokens: Some(0),
                cache_creation_input_tokens: Some(0),
                cache_read_input_tokens: Some(0),
                cache_write_input_tokens: Some(0),
            }),
            Ok(LLMChunk::Done),
        ]),
        &CancellationToken::new(),
        "session-provider-usage-zero",
    )
    .await
    .expect("zero snapshot");
    assert_eq!(
        explicit_zero.provider_usage,
        Some(ProviderUsageSnapshot {
            input_tokens: Some(0),
            output_tokens: Some(0),
            total_tokens: Some(0),
            reasoning_tokens: Some(0),
            cache_creation_input_tokens: Some(0),
            cache_read_input_tokens: Some(0),
            cache_write_input_tokens: Some(0),
        })
    );
}

#[tokio::test]
async fn provider_output_and_reasoning_reconcile_independently_in_both_orders() {
    let cases = [
        (Some(120), Some(20), 120, 20),
        (Some(0), Some(0), 0, 0),
        (None, Some(20), 56, 20),
        (Some(120), None, 120, 78),
    ];

    for (case_index, (provider_output, provider_reasoning, expected_output, expected_reasoning)) in
        cases.into_iter().enumerate()
    {
        for provider_first in [true, false] {
            let provider = LLMChunk::ProviderUsage {
                input_tokens: None,
                output_tokens: provider_output,
                total_tokens: None,
                reasoning_tokens: provider_reasoning,
                cache_creation_input_tokens: None,
                cache_read_input_tokens: None,
                cache_write_input_tokens: None,
            };
            let legacy = LLMChunk::UsageSummary {
                output_tokens: 56,
                thinking_tokens: 78,
            };
            let chunks = if provider_first {
                vec![provider, legacy, LLMChunk::Done]
            } else {
                vec![legacy, provider, LLMChunk::Done]
            };
            let output = consume_llm_stream_silent(
                build_stream(chunks.into_iter().map(Ok).collect()),
                &CancellationToken::new(),
                &format!("session-provider-output-{case_index}-{provider_first}"),
            )
            .await
            .expect("mixed provider and legacy usage");

            assert_eq!(output.output_tokens, expected_output);
            assert_eq!(output.thinking_tokens, expected_reasoning);
            assert_eq!(
                output.provider_usage,
                Some(ProviderUsageSnapshot {
                    input_tokens: None,
                    output_tokens: provider_output,
                    total_tokens: None,
                    reasoning_tokens: provider_reasoning,
                    cache_creation_input_tokens: None,
                    cache_read_input_tokens: None,
                    cache_write_input_tokens: None,
                })
            );

            let log_record = crate::token_usage_log::TokenUsageRecord::new(
                "2026-07-29T00:00:00Z".to_string(),
                "session-provider-output",
                "test-model",
                "openai",
                1,
                None,
                output.cache_creation_input_tokens,
                output.cache_read_input_tokens,
                output
                    .provider_usage
                    .and_then(|usage| usage.cache_write_input_tokens)
                    .unwrap_or(0),
                output.input_tokens,
                output.output_tokens,
                output.thinking_tokens,
                crate::token_usage_log::ContextManagementTelemetry::default(),
            );
            assert_eq!(log_record.output_tokens, expected_output);
            assert_eq!(log_record.thinking_tokens, expected_reasoning);
        }
    }
}

#[tokio::test]
async fn provider_snapshots_reconcile_anthropic_and_gemini_legacy_chunks_once() {
    let cases = [
        (10, 2, 3, 7, 0, 15, 7, None),
        (75, 0, 25, 20, 3, 100, 23, Some(3)),
    ];
    for (fresh, creation, read, legacy_output, thinking, input_total, output_total, reasoning) in
        cases
    {
        let snapshot = LLMChunk::ProviderUsage {
            input_tokens: Some(input_total),
            output_tokens: Some(output_total),
            total_tokens: None,
            reasoning_tokens: reasoning,
            cache_creation_input_tokens: (creation > 0).then_some(creation),
            cache_read_input_tokens: Some(read),
            cache_write_input_tokens: None,
        };
        let chunks = vec![
            Ok(LLMChunk::CacheUsage {
                cache_creation_input_tokens: creation,
                cache_read_input_tokens: read,
                input_tokens: fresh,
            }),
            Ok(LLMChunk::UsageSummary {
                output_tokens: legacy_output,
                thinking_tokens: thinking,
            }),
            Ok(snapshot.clone()),
            Ok(snapshot),
            Ok(LLMChunk::Done),
        ];
        let output = consume_llm_stream_silent(
            build_stream(chunks),
            &CancellationToken::new(),
            "synthetic-provider-usage",
        )
        .await
        .expect("provider usage stream");
        assert_eq!(output.input_tokens, fresh);
        assert_eq!(output.cache_creation_input_tokens, creation);
        assert_eq!(output.cache_read_input_tokens, read);
        assert_eq!(output.output_tokens, output_total);
        assert_eq!(output.thinking_tokens, thinking);
        let usage = output.provider_usage.expect("provider snapshot");
        assert_eq!(usage.input_tokens, Some(input_total));
        assert_eq!(usage.output_tokens, Some(output_total));
        assert_eq!(usage.reasoning_tokens, reasoning);
    }
}

#[tokio::test]
async fn provider_cache_reconciles_without_input_total_in_both_orders() {
    let cases = [
        (None, Some(50), 11, 50),
        (Some(0), Some(0), 0, 0),
        (Some(7), None, 7, 50),
    ];

    for (case_index, (provider_creation, provider_read, expected_creation, expected_read)) in
        cases.into_iter().enumerate()
    {
        for provider_first in [true, false] {
            let provider = LLMChunk::ProviderUsage {
                input_tokens: None,
                output_tokens: None,
                total_tokens: None,
                reasoning_tokens: None,
                cache_creation_input_tokens: provider_creation,
                cache_read_input_tokens: provider_read,
                cache_write_input_tokens: None,
            };
            let legacy = LLMChunk::CacheUsage {
                cache_creation_input_tokens: 11,
                cache_read_input_tokens: 50,
                input_tokens: 80,
            };
            let chunks = if provider_first {
                vec![provider, legacy, LLMChunk::Done]
            } else {
                vec![legacy, provider, LLMChunk::Done]
            };
            let output = consume_llm_stream_silent(
                build_stream(chunks.into_iter().map(Ok).collect()),
                &CancellationToken::new(),
                &format!("session-provider-cache-{case_index}-{provider_first}"),
            )
            .await
            .expect("mixed provider and legacy cache usage");

            assert_eq!(output.input_tokens, 80);
            assert_eq!(
                output.cache_creation_input_tokens, expected_creation,
                "provider creation availability must be order-independent"
            );
            assert_eq!(
                output.cache_read_input_tokens, expected_read,
                "provider read availability must be order-independent"
            );
            assert_eq!(
                output.provider_usage,
                Some(ProviderUsageSnapshot {
                    input_tokens: None,
                    output_tokens: None,
                    total_tokens: None,
                    reasoning_tokens: None,
                    cache_creation_input_tokens: provider_creation,
                    cache_read_input_tokens: provider_read,
                    cache_write_input_tokens: None,
                })
            );

            let log_record = crate::token_usage_log::TokenUsageRecord::new(
                "2026-07-29T00:00:00Z".to_string(),
                "session-provider-cache",
                "test-model",
                "openai",
                1,
                None,
                output.cache_creation_input_tokens,
                output.cache_read_input_tokens,
                output
                    .provider_usage
                    .and_then(|usage| usage.cache_write_input_tokens)
                    .unwrap_or(0),
                output.input_tokens,
                output.output_tokens,
                output.thinking_tokens,
                crate::token_usage_log::ContextManagementTelemetry::default(),
            );
            assert_eq!(log_record.cache_creation_input_tokens, expected_creation);
            assert_eq!(log_record.cache_read_input_tokens, expected_read);
        }
    }
}

#[tokio::test]
async fn openai_chat_usage_parser_reaches_stream_output_once() {
    let usage = parse_openai_compat_sse_data_strict(
        r#"{"id":"chatcmpl_1","choices":[],"usage":{"prompt_tokens":1000,"completion_tokens":120,"prompt_tokens_details":{"cached_tokens":768},"completion_tokens_details":{"reasoning_tokens":20}}}"#,
    )
    .expect("chat usage chunk");
    assert!(matches!(usage, LLMChunk::ProviderUsage { .. }));

    let stream = build_stream(vec![Ok(usage), Ok(LLMChunk::Done)]);
    let output = consume_llm_stream_silent(
        stream,
        &CancellationToken::new(),
        "session-openai-chat-usage",
    )
    .await
    .expect("stream should succeed");

    assert_eq!(output.input_tokens, 232);
    assert_eq!(output.output_tokens, 120);
    assert_eq!(output.thinking_tokens, 20);
    assert_eq!(output.cache_creation_input_tokens, 0);
    assert_eq!(output.cache_read_input_tokens, 768);
    assert_eq!(
        output.provider_usage.and_then(|usage| usage.input_tokens),
        Some(1000)
    );
}

#[tokio::test]
async fn openai_responses_completed_usage_reaches_stream_output_once() {
    let mut parser = ResponsesSseParser::new();
    let chunks = parser
        .handle_event_multi(
            "response.completed",
            r#"{"type":"response.completed","response":{"id":"resp_usage","output":[{"id":"msg_usage","type":"message","content":[{"type":"output_text","text":"answer"}]}],"usage":{"input_tokens":55,"output_tokens":21,"input_tokens_details":{"cached_tokens":13},"output_tokens_details":{"reasoning_tokens":8}}}}"#,
        )
        .expect("responses completed event");

    assert_eq!(
        chunks
            .iter()
            .filter(|chunk| matches!(chunk, LLMChunk::ProviderUsage { .. }))
            .count(),
        1
    );
    assert!(chunks
        .iter()
        .all(|chunk| !matches!(chunk, LLMChunk::CacheUsage { .. })));

    let stream = build_stream(chunks.into_iter().map(Ok).collect());
    let output = consume_llm_stream_silent(
        stream,
        &CancellationToken::new(),
        "session-openai-responses-usage",
    )
    .await
    .expect("stream should succeed");

    assert_eq!(output.response_id.as_deref(), Some("resp_usage"));
    assert_eq!(output.content, "answer");
    assert_eq!(output.input_tokens, 42);
    assert_eq!(output.output_tokens, 21);
    assert_eq!(output.thinking_tokens, 8);
    assert_eq!(output.cache_creation_input_tokens, 0);
    assert_eq!(output.cache_read_input_tokens, 13);
    assert_eq!(
        output.provider_usage.and_then(|usage| usage.input_tokens),
        Some(55)
    );
}

#[tokio::test]
async fn provider_total_clamps_flat_cache_subset_without_mutating_raw_snapshot() {
    let aggregate_overflow = consume_llm_stream_silent(
        build_stream(vec![
            Ok(LLMChunk::ProviderUsage {
                input_tokens: Some(100),
                output_tokens: None,
                total_tokens: None,
                reasoning_tokens: None,
                cache_creation_input_tokens: Some(50),
                cache_read_input_tokens: Some(80),
                cache_write_input_tokens: None,
            }),
            Ok(LLMChunk::Done),
        ]),
        &CancellationToken::new(),
        "session-provider-cache-overflow",
    )
    .await
    .expect("aggregate cache overflow");

    assert_eq!(aggregate_overflow.input_tokens, 0);
    assert_eq!(aggregate_overflow.cache_read_input_tokens, 80);
    assert_eq!(aggregate_overflow.cache_creation_input_tokens, 20);
    assert_eq!(
        aggregate_overflow.input_tokens
            + aggregate_overflow.cache_read_input_tokens
            + aggregate_overflow.cache_creation_input_tokens,
        100
    );
    assert_eq!(
        aggregate_overflow.provider_usage,
        Some(ProviderUsageSnapshot {
            input_tokens: Some(100),
            output_tokens: None,
            total_tokens: None,
            reasoning_tokens: None,
            cache_creation_input_tokens: Some(50),
            cache_read_input_tokens: Some(80),
            cache_write_input_tokens: None,
        }),
        "raw anomalous provider values remain available for diagnostics"
    );

    let cache_exceeds_input = consume_llm_stream_silent(
        build_stream(vec![
            Ok(LLMChunk::ProviderUsage {
                input_tokens: Some(100),
                output_tokens: None,
                total_tokens: None,
                reasoning_tokens: None,
                cache_creation_input_tokens: Some(30),
                cache_read_input_tokens: Some(120),
                cache_write_input_tokens: None,
            }),
            Ok(LLMChunk::Done),
        ]),
        &CancellationToken::new(),
        "session-provider-cache-exceeds-input",
    )
    .await
    .expect("cache exceeds input");

    assert_eq!(cache_exceeds_input.input_tokens, 0);
    assert_eq!(cache_exceeds_input.cache_read_input_tokens, 100);
    assert_eq!(cache_exceeds_input.cache_creation_input_tokens, 0);
    assert_eq!(
        cache_exceeds_input.input_tokens
            + cache_exceeds_input.cache_read_input_tokens
            + cache_exceeds_input.cache_creation_input_tokens,
        100,
        "normalized compatibility fields never exceed authoritative input"
    );
}

#[tokio::test]
async fn consume_llm_stream_returns_single_prefix_stream_error_message() {
    let stream = build_stream(vec![Err(LLMError::Stream(
        "Transport error: error decoding response body".to_string(),
    ))]);

    let (event_tx, mut event_rx) = mpsc::channel::<AgentEvent>(4);
    let err =
        match consume_llm_stream(stream, &event_tx, &CancellationToken::new(), "session-3").await {
            Ok(_) => panic!("stream should fail"),
            Err(err) => err,
        };

    match err {
        AgentError::LLM(message) => {
            assert_eq!(
                message,
                "Stream error: Transport error: error decoding response body"
            );
            assert!(!message.starts_with("Stream error: Stream error:"));
        }
        other => panic!("expected AgentError::LLM, got {other:?}"),
    }

    assert!(matches!(event_rx.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn stop_interrupts_blocked_stream_delivery_without_waiting_for_a_reader() {
    let (tx, mut rx) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    let context = timeout_context(60, 60, 60);
    let stream = build_stream(vec![
        Ok(LLMChunk::Token("partial".into())),
        Ok(LLMChunk::Token("later".into())),
    ]);
    let consume = super::consume_llm_stream_for_round(
        stream,
        Some(&tx),
        &cancel,
        "blocked-delivery",
        &context,
        None,
        None,
    );
    tokio::pin!(consume);
    // VisibleMessageStart fills the only slot. The token cannot be sent.
    assert!(futures::poll!(&mut consume).is_pending());
    assert_eq!(tx.capacity(), 0);
    cancel.cancel();
    let std::task::Poll::Ready(Err(failure)) = futures::poll!(&mut consume) else {
        panic!("Stop must interrupt a blocked token send on the next poll");
    };
    assert!(matches!(failure.error, AgentError::Cancelled));
    assert_eq!(failure.partial_output.content, "partial");
    assert!(matches!(
        rx.try_recv(),
        Ok(AgentEvent::VisibleMessageStart { .. })
    ));
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn consume_llm_stream_aborts_already_cancelled_stalled_stream() {
    // A provider stream that never yields and never ends. Before the `select!`
    // fix, `.next().await` would block forever; now a cancelled token must
    // return promptly instead of hanging.
    let stream: LLMStream = Box::pin(stream::pending());
    let cancel = CancellationToken::new();
    cancel.cancel();

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        consume_llm_stream_silent(stream, &cancel, "session-cancelled"),
    )
    .await
    .expect("must not hang: cancellation should interrupt the stalled stream");

    assert!(matches!(result, Err(AgentError::Cancelled)));
}

#[tokio::test]
async fn consume_llm_stream_interrupts_blocked_next_on_mid_stream_cancel() {
    // Proves a *blocked* `stream.next().await` (not just between chunks) is
    // interrupted when the token is cancelled while the consume call is running.
    let stream: LLMStream = Box::pin(stream::pending());
    let cancel = CancellationToken::new();
    let canceller = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        canceller.cancel();
    });

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        consume_llm_stream_silent(stream, &cancel, "session-cancel-mid"),
    )
    .await
    .expect("must not hang: mid-stream cancellation should interrupt the blocked next()");

    assert!(matches!(result, Err(AgentError::Cancelled)));
}

#[tokio::test(start_paused = true)]
async fn stalled_stream_bootstrap_times_out_before_response_headers() {
    let context = timeout_context(2, 20, 20);
    let result = await_stream_bootstrap(
        std::future::pending::<()>(),
        &CancellationToken::new(),
        "session-bootstrap-timeout",
        &context,
    )
    .await;

    let timeout = match result {
        Err(AgentError::StreamTimeout(timeout)) => timeout,
        Err(other) => panic!("expected bootstrap StreamTimeout, got {other:?}"),
        Ok(_) => panic!("expected bootstrap StreamTimeout, got success"),
    };
    assert_eq!(timeout.phase(), StreamTimeoutPhase::Bootstrap);
    assert!(timeout.retry_safe());
    assert!(!timeout.semantic_output_started());
    let message = timeout.to_string();
    assert!(message.contains("phase=bootstrap"));
    assert!(message.contains("deadline_ms=2000"));
    assert!(message.contains("provider=test-provider"));
    assert!(message.contains("model=test-model"));
    assert!(message.contains("last_transport_ms_ago=2000"));
    assert!(message.contains("last_semantic_ms_ago=never"));
    assert!(message.contains("retry_safe=true"));
    assert!(timeout.last_http_retry().is_none());
}

/// A managed headers attempt owns its own deadline. Configuring that deadline
/// above `transport_idle_timeout_secs` must not let the outer bootstrap
/// watchdog fabricate a timeout for a request that is still legitimately in
/// flight: the deadline being raised is what makes slow first-byte routes
/// survivable in the first place.
#[tokio::test]
async fn managed_headers_attempt_may_outlive_the_transport_idle_deadline() {
    use std::sync::Arc;

    use bamboo_llm::retry::{
        observe_initial_http_retries, send_provider_request, InitialHttpRetryObserver, RetryConfig,
    };
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::await_stream_bootstrap_observed;

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(2_500)))
        .mount(&server)
        .await;
    let client = reqwest::Client::new();
    let url = format!("{}/chat/completions", server.uri());
    let retry_config = RetryConfig {
        max_attempts: 1,
        base_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(5),
    };
    // A one-second transport idle deadline, far below the 2.5s managed send.
    let context = timeout_context(1, 20, 20).begin_request();
    let observer = Arc::new(InitialHttpRetryObserver::default());

    let result = await_stream_bootstrap_observed(
        observe_initial_http_retries(observer.clone(), async {
            send_provider_request(&retry_config, "test", || client.post(&url)).await
        }),
        &CancellationToken::new(),
        "session-managed-bootstrap-outlives-idle",
        &context,
        observer,
    )
    .await;

    match result {
        Ok(Ok(response)) => assert!(response.status().is_success()),
        Ok(Err(error)) => panic!("managed send failed: {error:?}"),
        Err(error) => panic!("the outer watchdog must defer to the managed policy: {error:?}"),
    }
}

#[tokio::test]
async fn rate_limited_bootstrap_timeout_keeps_the_observed_http_status() {
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "2")
                .set_body_string("private provider response body"),
        )
        .mount(&server)
        .await;
    let client = reqwest::Client::new();
    let url = format!("{}/responses", server.uri());
    let retry_config = bamboo_llm::retry::RetryConfig {
        max_attempts: 2,
        base_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(5),
    };
    let context = timeout_context(1, 20, 20).begin_request();

    let result = await_stream_bootstrap(
        bamboo_llm::retry::send_with_retry(&retry_config, "test", || client.post(&url)),
        &CancellationToken::new(),
        "session-rate-limited-bootstrap",
        &context,
    )
    .await;

    let timeout = match result {
        Err(AgentError::StreamTimeout(timeout)) => timeout,
        Err(other) => panic!("expected bootstrap StreamTimeout, got {other:?}"),
        Ok(_) => panic!("expected bootstrap StreamTimeout, got success"),
    };
    assert_eq!(timeout.phase(), StreamTimeoutPhase::Bootstrap);
    // The legacy helper keeps its finite headers owner, but an outer turn
    // retry must not reset a server-directed backoff that has already begun.
    assert!(!timeout.retry_safe());
    assert_eq!(
        timeout.last_http_retry(),
        Some((429, Duration::from_secs(2)))
    );
    let message = timeout.to_string();
    assert!(message.contains("last_http_status=429, retry_delay_ms=2000"));
    assert!(!message.contains("private provider response body"));
    assert!(message.contains("retry_safe=false"));
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn auxiliary_stream_timeout_does_not_authorize_turn_replay() {
    let context = StreamTimeoutContext::new(
        StreamTimeoutConfig {
            transport_idle_timeout_secs: 2,
            first_semantic_timeout_secs: 20,
            semantic_idle_timeout_secs: 20,
        },
        Some("aux-provider"),
        Some("aux-model"),
    )
    .begin_request();
    let result = await_stream_bootstrap(
        std::future::pending::<()>(),
        &CancellationToken::new(),
        "session-aux-bootstrap-timeout",
        &context,
    )
    .await;

    let timeout = match result {
        Err(AgentError::StreamTimeout(timeout)) => timeout,
        Err(other) => panic!("expected bootstrap StreamTimeout, got {other:?}"),
        Ok(_) => panic!("expected bootstrap StreamTimeout, got success"),
    };
    assert_eq!(timeout.phase(), StreamTimeoutPhase::Bootstrap);
    assert!(!timeout.retry_safe());
    assert!(!timeout.semantic_output_started());
    assert!(timeout.to_string().contains("retry_safe=false"));
}

#[tokio::test(start_paused = true)]
async fn bootstrap_time_counts_toward_first_semantic_deadline() {
    let started_at = tokio::time::Instant::now();
    let context = timeout_context(10, 2, 20).begin_request();
    await_stream_bootstrap(
        async { tokio::time::sleep(Duration::from_secs(1)).await },
        &CancellationToken::new(),
        "session-bootstrap-semantic-budget",
        &context,
    )
    .await
    .expect("bootstrap should complete inside the transport deadline");

    let result = consume_llm_stream_internal(
        Box::pin(stream::pending()),
        None,
        &CancellationToken::new(),
        "session-bootstrap-semantic-budget",
        &context,
    )
    .await;

    let timeout = match result {
        Err(AgentError::StreamTimeout(timeout)) => timeout,
        Err(other) => panic!("expected first-semantic StreamTimeout, got {other:?}"),
        Ok(_) => panic!("expected first-semantic StreamTimeout, got success"),
    };
    assert_eq!(timeout.phase(), StreamTimeoutPhase::FirstSemantic);
    assert!(timeout.retry_safe());
    assert_eq!(started_at.elapsed(), Duration::from_secs(2));
}

#[tokio::test(start_paused = true)]
async fn truly_silent_transport_times_out_with_actionable_diagnostic() {
    let stream: LLMStream = Box::pin(stream::pending());
    let context = timeout_context(2, 20, 20);

    let result = consume_llm_stream_internal(
        stream,
        None,
        &CancellationToken::new(),
        "session-transport-timeout",
        &context,
    )
    .await;

    let timeout = match result {
        Err(AgentError::StreamTimeout(timeout)) => timeout,
        Err(other) => panic!("expected transport StreamTimeout, got {other:?}"),
        Ok(_) => panic!("expected transport StreamTimeout, got success"),
    };
    assert_eq!(timeout.phase(), StreamTimeoutPhase::TransportIdle);
    assert!(timeout.retry_safe());
    let message = timeout.to_string();
    assert!(message.contains("phase=transport_idle"));
    assert!(message.contains("deadline_ms=2000"));
    assert!(message.contains("provider=test-provider"));
    assert!(message.contains("model=test-model"));
    assert!(message.contains("last_transport_ms_ago=2000"));
    assert!(message.contains("last_semantic_ms_ago=never"));
    assert!(message.contains("semantic_output_started=false"));
    assert!(message.contains("retry_safe=true"));
    assert!(!message.contains("prompt"));
}

#[tokio::test(start_paused = true)]
async fn stream_stall_after_semantic_output_is_not_retry_safe() {
    let stream: LLMStream = Box::pin(
        stream::once(async { Ok::<_, LLMError>(LLMChunk::Token("first".to_string())) })
            .chain(stream::pending()),
    );
    let context = timeout_context(2, 20, 20);

    let result = consume_llm_stream_internal(
        stream,
        None,
        &CancellationToken::new(),
        "session-timeout",
        &context,
    )
    .await;

    let timeout = match result {
        Err(AgentError::StreamTimeout(timeout)) => timeout,
        Err(other) => panic!("expected transport StreamTimeout, got {other:?}"),
        Ok(_) => panic!("expected transport StreamTimeout, got success"),
    };
    assert_eq!(timeout.phase(), StreamTimeoutPhase::TransportIdle);
    assert!(!timeout.retry_safe());
    let message = timeout.to_string();
    assert!(message.contains("phase=transport_idle"));
    assert!(message.contains("semantic_output_started=true"));
    assert!(message.contains("retry_safe=false"));
}

#[tokio::test(start_paused = true)]
async fn transport_keepalives_allow_first_semantic_output_after_120_seconds() {
    let stream: LLMStream = Box::pin(stream::unfold(0u8, |step| async move {
        match step {
            0..=4 => {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Some((Ok::<_, LLMError>(LLMChunk::TransportActivity), step + 1))
            }
            5 => {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Some((Ok::<_, LLMError>(LLMChunk::Token("late".to_string())), 6))
            }
            6 => Some((Ok::<_, LLMError>(LLMChunk::Done), 7)),
            _ => None,
        }
    }));
    let context = timeout_context(60, 240, 60);

    let output = consume_llm_stream_internal(
        stream,
        None,
        &CancellationToken::new(),
        "session-keepalive",
        &context,
    )
    .await
    .expect("stream should succeed");

    assert_eq!(output.content, "late");
}

#[tokio::test(start_paused = true)]
async fn transport_keepalives_allow_midstream_semantic_gap_after_120_seconds() {
    let stream: LLMStream = Box::pin(
        stream::once(async { Ok::<_, LLMError>(LLMChunk::Token("first".to_string())) }).chain(
            stream::unfold(0u8, |step| async move {
                match step {
                    0..=4 => {
                        tokio::time::sleep(Duration::from_secs(30)).await;
                        Some((Ok::<_, LLMError>(LLMChunk::TransportActivity), step + 1))
                    }
                    5 => {
                        tokio::time::sleep(Duration::from_secs(30)).await;
                        Some((Ok::<_, LLMError>(LLMChunk::Token("second".to_string())), 6))
                    }
                    6 => Some((Ok::<_, LLMError>(LLMChunk::Done), 7)),
                    _ => None,
                }
            }),
        ),
    );
    let context = timeout_context(60, 240, 240);

    let output = consume_llm_stream_internal(
        stream,
        None,
        &CancellationToken::new(),
        "session-midstream-keepalive",
        &context,
    )
    .await
    .expect("live stream should survive a 180-second semantic gap");

    assert_eq!(output.content, "firstsecond");
}

#[tokio::test(start_paused = true)]
async fn sse_comment_heartbeats_survive_transport_timeout_until_responses_completion() {
    let chunks = vec![
        (
            Duration::ZERO,
            bytes::Bytes::from_static(
                b"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"first\"}\n\n",
            ),
        ),
        (
            Duration::from_secs(30),
            bytes::Bytes::from_static(b": keep-alive\n\n"),
        ),
        (
            Duration::from_secs(30),
            bytes::Bytes::from_static(b": keep-alive\n\n"),
        ),
        (
            Duration::from_secs(30),
            bytes::Bytes::from_static(b": keep-alive\n\n"),
        ),
        (
            Duration::from_secs(30),
            bytes::Bytes::from_static(b": keep-alive\n\n"),
        ),
        (
            Duration::from_secs(30),
            bytes::Bytes::from_static(
                b"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"second\"}\n\n",
            ),
        ),
        (
            Duration::ZERO,
            bytes::Bytes::from_static(
                b"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_done\"}}\n\n",
            ),
        ),
    ];
    let body_stream = stream::unfold(chunks.into_iter(), |mut chunks| async move {
        let (delay, chunk) = chunks.next()?;
        tokio::time::sleep(delay).await;
        Some((Ok::<_, std::io::Error>(chunk), chunks))
    });
    let response = reqwest::Response::from(
        http::Response::builder()
            .status(200)
            .header("content-type", "text/event-stream")
            .body(reqwest::Body::wrap_stream(body_stream))
            .expect("http response"),
    );
    let mut parser = ResponsesSseParser::new();
    let stream = llm_stream_from_sse_multi_requiring_done(
        response,
        move |event, data| parser.handle_event_multi(event, data),
        "OpenAI Responses",
    );
    let context = timeout_context(45, 200, 200);

    let output = consume_llm_stream_internal(
        stream,
        None,
        &CancellationToken::new(),
        "session-comment-heartbeat",
        &context,
    )
    .await
    .expect("comment heartbeats should preserve transport liveness");

    assert_eq!(output.content, "firstsecond");
    assert_eq!(output.response_id.as_deref(), Some("resp_done"));
}

#[tokio::test(start_paused = true)]
async fn managed_watchdog_distinguishes_activity_without_retaining_content() {
    let session = bamboo_domain::Session::new("managed-stream", "test-model");
    for started in [false, true] {
        for (chunk, category) in [
            (LLMChunk::TransportActivity, "transport_marker"),
            (LLMChunk::Token(String::new()), "empty_delta"),
            (
                LLMChunk::UsageSummary {
                    output_tokens: 777,
                    thinking_tokens: 888,
                },
                "usage",
            ),
            (LLMChunk::ResponseId("PRIVATE_RESPONSE".into()), "protocol"),
        ] {
            let mut context = timeout_context(5, 3, 3).begin_request();
            context.managed_response_established();
            let stream = stream::iter(started.then(|| Ok(LLMChunk::Token("PRIVATE_TEXT".into()))))
                .chain(stream::once(async move {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    Ok(chunk)
                }))
                .chain(stream::pending());
            let begin = tokio::time::Instant::now();
            let error = consume_llm_stream_internal(
                Box::pin(stream),
                None,
                &CancellationToken::new(),
                &session.id,
                &context,
            )
            .await
            .err()
            .expect("stream must time out");
            assert_eq!(begin.elapsed(), Duration::from_secs(3));
            let AgentError::StreamTimeout(ref timeout) = error else {
                panic!("{error}")
            };
            assert!(!timeout.retry_safe());
            let receipt = timeout.diagnostic(&session).unwrap();
            assert!(receipt.matches_error_message(&error.to_string()));
            let wire = serde_json::to_value(&receipt).unwrap();
            assert_eq!(
                wire["phase"],
                if started {
                    "semantic_idle"
                } else {
                    "first_semantic"
                }
            );
            assert_eq!(wire["deadline_ms"], 3000);
            assert_eq!(wire["last_transport_ms_ago"], 1000);
            assert_eq!(wire["semantic_output_started"], started);
            assert_eq!(wire["retry_safe"], false);
            assert!(!wire.to_string().contains("PRIVATE_"));
            assert!(!error.to_string().contains("PRIVATE_"));
            assert_eq!(wire["last_activity"], category);
            assert!(error
                .to_string()
                .contains(&format!(", last_activity={category}.")));
            let mut stored = session.clone();
            assert!(stored.record_llm_request_diagnostic(receipt.clone()));
            stored.set_last_run_error(error.to_string());
            assert_eq!(stored.last_run_diagnostic(), Some(receipt));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn watchdog_reports_combined_activity_without_guessing_what_a_marker_means() {
    let mut context = timeout_context(5, 3, 3);
    let input = stream::once(async { Ok(LLMChunk::Token("withheld".into())) });
    let buffered = context
        .observe_answer_before_masking(Box::pin(input))
        .map(|_| Ok(LLMChunk::TransportActivity))
        .chain(stream::pending());
    let error = consume_llm_stream_internal(
        Box::pin(buffered),
        None,
        &CancellationToken::new(),
        "masked",
        &context,
    )
    .await
    .err()
    .unwrap();
    assert!(error.to_string().contains("phase=semantic_idle"));
    assert!(error.to_string().contains("last_activity=unknown"));
    assert!(!error.to_string().contains("withheld"));
}

#[tokio::test(start_paused = true)]
async fn keepalives_do_not_make_first_semantic_deadline_unbounded() {
    let stream: LLMStream = Box::pin(stream::unfold((), |_| async {
        tokio::time::sleep(Duration::from_secs(20)).await;
        Some((Ok::<_, LLMError>(LLMChunk::TransportActivity), ()))
    }));
    let context = timeout_context(60, 120, 120);

    let result = consume_llm_stream_internal(
        stream,
        None,
        &CancellationToken::new(),
        "session-first-semantic",
        &context,
    )
    .await;

    let timeout = match result {
        Err(AgentError::StreamTimeout(timeout)) => timeout,
        Err(other) => panic!("expected first-semantic StreamTimeout, got {other:?}"),
        Ok(_) => panic!("expected first-semantic StreamTimeout, got success"),
    };
    assert_eq!(timeout.phase(), StreamTimeoutPhase::FirstSemantic);
    assert!(timeout.retry_safe());
    let message = timeout.to_string();
    assert!(message.contains("phase=first_semantic"));
    assert!(message.contains("semantic_output_started=false"));
}

#[tokio::test(start_paused = true)]
async fn keepalives_do_not_hide_midstream_semantic_stall() {
    let stream: LLMStream = Box::pin(
        stream::once(async { Ok::<_, LLMError>(LLMChunk::Token("first".to_string())) }).chain(
            stream::unfold((), |_| async {
                tokio::time::sleep(Duration::from_secs(20)).await;
                Some((Ok::<_, LLMError>(LLMChunk::TransportActivity), ()))
            }),
        ),
    );
    let context = timeout_context(60, 120, 90);

    let result = consume_llm_stream_internal(
        stream,
        None,
        &CancellationToken::new(),
        "session-semantic-stall",
        &context,
    )
    .await;

    let timeout = match result {
        Err(AgentError::StreamTimeout(timeout)) => timeout,
        Err(other) => panic!("expected semantic-idle StreamTimeout, got {other:?}"),
        Ok(_) => panic!("expected semantic-idle StreamTimeout, got success"),
    };
    assert_eq!(timeout.phase(), StreamTimeoutPhase::SemanticIdle);
    assert!(!timeout.retry_safe());
    let message = timeout.to_string();
    assert!(message.contains("phase=semantic_idle"));
    assert!(message.contains("semantic_output_started=true"));
    assert!(message.contains("retry_safe=false"));
}

#[tokio::test]
async fn consume_llm_stream_continues_when_subscriber_disconnects() {
    // Issue #23: when the subscriber drops its receiver, every token send
    // fails. Previously this was `let _ = event_tx.send(...).await;`, so the
    // failure was invisible (no log). The send must not panic and — because
    // accumulation happens *before* the forward — the stream must still
    // complete and return its full content. The failure path now emits a warn
    // instead of silently swallowing; the await (backpressure) semantics are
    // preserved (no try_send / timeout drop is introduced).
    let stream = build_stream(vec![
        Ok(LLMChunk::ReasoningToken("think".to_string())),
        Ok(LLMChunk::Token("hello".to_string())),
        Ok(LLMChunk::Token("world".to_string())),
        Ok(LLMChunk::Done),
    ]);

    // Create the channel and immediately drop the receiver, modelling a
    // subscriber that disconnected before streaming began. A capacity of 1 is
    // deliberate: it forces every send straight onto the disconnected path.
    let (event_tx, event_rx) = mpsc::channel::<AgentEvent>(1);
    drop(event_rx);

    // Must not panic, hang, or error despite every event send failing.
    let output = tokio::time::timeout(
        Duration::from_secs(5),
        consume_llm_stream(
            stream,
            &event_tx,
            &CancellationToken::new(),
            "session-disconnect",
        ),
    )
    .await
    .expect("stream must complete when the subscriber is disconnected, not hang")
    .expect("stream should succeed even though event sends fail");

    // Content is accumulated into `state` before the forward attempt, so it is
    // fully preserved regardless of the event channel state. This is the key
    // behavioral guarantee: a dropped subscriber must never corrupt the run.
    assert_eq!(output.reasoning_content, "think");
    assert_eq!(output.content, "helloworld");
    assert_eq!(output.token_count, 10);
}

#[tokio::test]
async fn managed_headers_policy_outlives_outer_bootstrap_idle_without_losing_cancellation() {
    use bamboo_llm::{providers::anthropic::AnthropicProvider, LLMProvider};
    use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(1200))
                .set_body_string("unread controlled body"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = AnthropicProvider::new("fixture-only").with_base_url(server.uri());
    let context = timeout_context(1, 1, 1).begin_request();
    let cancel = CancellationToken::new();
    let result = await_stream_bootstrap(
        provider.chat_stream(&[], &[], Some(128), "controlled"),
        &cancel,
        "managed-headers",
        &context,
    )
    .await;
    assert!(
        result.unwrap().is_ok(),
        "headers have their own finite policy; outer idle must not reset it"
    );
}

#[tokio::test(start_paused = true)]
async fn managed_response_starts_a_fresh_bounded_stream_watchdog_and_forbids_turn_replay() {
    let mut context = timeout_context(1, 1, 1)
        .allow_turn_retry_before_semantic_output()
        .begin_request();
    tokio::time::advance(Duration::from_secs(30)).await;
    context.managed_response_established();
    let output = consume_llm_stream_internal(
        build_stream(vec![
            Ok(LLMChunk::Token("original".into())),
            Ok(LLMChunk::Done),
        ]),
        None,
        &CancellationToken::new(),
        "managed-stream",
        &context,
    )
    .await;
    assert!(
        output.is_ok(),
        "headers wait must not consume the new stream's first-semantic allowance"
    );
    let error = consume_llm_stream_internal(
        Box::pin(stream::pending()),
        None,
        &CancellationToken::new(),
        "managed-stream",
        &context,
    )
    .await
    .err()
    .expect("managed stream must time out");
    assert!(matches!(error, AgentError::StreamTimeout(t) if !t.retry_safe()));
}

#[tokio::test]
async fn managed_send_does_not_disable_the_outer_watchdog_for_a_later_provider_hang() {
    use bamboo_llm::{providers::anthropic::AnthropicProvider, LLMProvider};
    use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("controlled body"))
        .expect(1)
        .mount(&server)
        .await;
    let provider = AnthropicProvider::new("fixture-only").with_base_url(server.uri());
    let future = async {
        let _stream = provider
            .chat_stream(&[], &[], Some(128), "controlled")
            .await
            .unwrap();
        std::future::pending::<()>().await;
    };
    let context = timeout_context(1, 1, 1)
        .allow_turn_retry_before_semantic_output()
        .begin_request();
    let cancel = CancellationToken::new();
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        await_stream_bootstrap(future, &cancel, "managed-post-send-hang", &context),
    )
    .await
    .expect("the post-send bootstrap remains bounded");
    assert!(matches!(result, Err(AgentError::StreamTimeout(t)) if !t.retry_safe()));
}

#[tokio::test(start_paused = true)]
async fn headless_stream_disconnect_splits_only_the_unproductive_first_wait() {
    let backoff = Duration::from_millis(400);
    for (case, available, expected, retry) in [
        ("active_transport", 10_400, 5_000, true),
        ("silent", 10_400, 5_000, true),
        ("short", 2_399, 30_000, false),
        ("replacement", 5_000, 5_000, false),
        ("configured_limit", 90_000, 30_000, true),
        ("member", 90_000, 15_000, true),
        ("member_short", 6_400, 3_000, true),
        ("member_retry", 90_000, 30_000, false),
        ("member_barrier", 90_000, 30_000, false),
        ("metadata", 10_400, 10_400, false),
        ("metadata_configured", 90_000, 30_000, false),
        ("started", 10_400, 9_000, false),
        ("cancel", 10_400, 0, false),
    ] {
        let mut context = timeout_context(40, 30, 9);
        context.managed_response_established();
        context.stage_initial_reasoning = !matches!(case, "replacement" | "member_retry");
        context.allocate_private_wait(
            Duration::from_millis(available),
            backoff,
            case.starts_with("member")
                .then_some(Duration::from_secs(15)),
        );
        let first = match case {
            "metadata" | "metadata_configured" | "member_barrier" => {
                Some(LLMChunk::ReasoningSignature("protected".into()))
            }
            "started" => Some(LLMChunk::ReasoningToken("productive".into())),
            _ => None,
        };
        let stream =
            stream::iter(first.map(Ok)).chain(stream::repeat(()).then(move |_| async move {
                if case == "silent" {
                    std::future::pending::<()>().await;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
                Ok(LLMChunk::TransportActivity)
            }));
        let cancel = CancellationToken::new();
        if case == "cancel" {
            cancel.cancel();
        }
        let start = tokio::time::Instant::now();
        let failure = super::consume_llm_stream_for_round(
            Box::pin(stream),
            None,
            &cancel,
            "bounded",
            &context,
            None,
            None,
        )
        .await
        .err()
        .unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(expected), "{case}");
        assert_eq!(
            failure.partial_output.private_stream_retry.is_ok(),
            retry,
            "{case}"
        );
        if case == "cancel" {
            assert!(matches!(failure.error, AgentError::Cancelled));
        } else {
            let AgentError::StreamTimeout(timeout) = failure.error else {
                panic!("{case}")
            };
            assert_eq!(timeout.semantic_output_started(), case == "started");
            assert!(!timeout.retry_safe(), "no outer turn replay");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn direct_read_watchdog_only_replaces_unissued_private_progress() {
    for (case, expected, eligible) in [
        ("private", 15, true),
        ("short_idle", 6, true),
        ("private_tool", 15, true),
        ("dispatch_parent", 15, true),
        ("dispatch_parent_replacement", 40, false),
        ("private_transport", 15, true),
        ("continued", 25, true),
        ("visible", 40, false),
        ("signature", 40, false),
        ("replacement", 40, false),
        ("ordinary", 40, false),
    ] {
        let mut context = timeout_context(60, 50, if case == "short_idle" { 6 } else { 40 });
        context.managed_response_established();
        let parent = case.starts_with("dispatch_parent");
        context.stage_initial_reasoning = !case.ends_with("replacement");
        context.allocate_private_wait(
            Duration::from_secs(90),
            Duration::from_millis(400),
            (case != "ordinary" && !parent).then_some(Duration::from_secs(15)),
        );
        if parent {
            let original_wait = context.first_semantic_wait(true);
            context.cap_staged_idle(Duration::from_secs(15));
            assert_eq!(context.first_semantic_wait(true), original_wait);
            assert!(original_wait > Duration::from_secs(15));
            assert_eq!(context.semantic_idle_wait(false), Duration::from_secs(40));
        }
        let mut frames = vec![(0, LLMChunk::ReasoningToken("staged".into()))];
        match case {
            "private_tool" => frames.push((
                0,
                LLMChunk::ToolCallsIndexed(vec![(
                    0,
                    ToolCall::function("call", "Read", "{\"file"),
                )]),
            )),
            "continued" => frames.push((10, LLMChunk::ReasoningToken("progress".into()))),
            "visible" => frames.push((0, LLMChunk::Token("visible".into()))),
            "signature" => frames.push((0, LLMChunk::ReasoningSignature("protected".into()))),
            _ => {}
        }
        let prefix = stream::iter(frames).then(|(delay, frame)| async move {
            if delay > 0 {
                tokio::time::sleep(Duration::from_secs(delay)).await;
            }
            Ok(frame)
        });
        let pending = stream::repeat(()).then(move |_| async move {
            if case != "private_transport" {
                std::future::pending::<()>().await;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
            Ok(LLMChunk::TransportActivity)
        });
        let (tx, mut rx) = mpsc::channel(16);
        let start = tokio::time::Instant::now();
        let failure = super::consume_llm_stream_for_round(
            Box::pin(prefix.chain(pending)),
            Some(&tx),
            &CancellationToken::new(),
            "watchdog",
            &context,
            None,
            None,
        )
        .await
        .err()
        .unwrap();
        assert_eq!(start.elapsed(), Duration::from_secs(expected), "{case}");
        assert_eq!(
            failure.partial_output.private_stream_retry.is_ok(),
            eligible,
            "{case}"
        );
        let AgentError::StreamTimeout(timeout) = failure.error else {
            panic!("{case}")
        };
        assert!(timeout.semantic_output_started());
        assert!(!timeout.retry_safe(), "never a generic turn retry");
        if eligible {
            while let Ok(event) = rx.try_recv() {
                assert!(
                    matches!(event, AgentEvent::ReasoningToken { content } if content.is_empty())
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn headless_stream_disconnect_signature_releases_reserved_wait_for_original_stream() {
    // A barrier can also arrive exactly when the split timer becomes ready.
    for at in [0, 5] {
        let mut context = timeout_context(40, 30, 9);
        context.managed_response_established();
        context.stage_initial_reasoning = true;
        context.allocate_private_wait(
            Duration::from_millis(10_400),
            Duration::from_millis(400),
            None,
        );
        let original = stream::iter([
            (at, LLMChunk::ReasoningSignature("protected".into())),
            (6 - at, LLMChunk::Token("valid".into())),
            (0, LLMChunk::Done),
        ])
        .then(|(s, chunk)| async move {
            if s > 0 {
                tokio::time::sleep(Duration::from_secs(s)).await;
            }
            Ok(chunk)
        });
        let start = tokio::time::Instant::now();
        let output = super::consume_llm_stream_for_round(
            Box::pin(original),
            None,
            &CancellationToken::new(),
            "bounded",
            &context,
            None,
            None,
        )
        .await
        .ok()
        .expect("the original stream must deliver its answer");
        assert_eq!(start.elapsed(), Duration::from_secs(6));
        assert_eq!(output.content, "valid");
        assert!(output.tool_calls.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn masking_withheld_text_advances_semantic_clock_but_pings_do_not() {
    for text in [true, false] {
        let mut context = timeout_context(30, 10, 10);
        context.stage_initial_reasoning = true;
        let input = stream::iter(0..5).then(move |_| async move {
            tokio::time::sleep(Duration::from_secs(4)).await;
            Ok(if text {
                LLMChunk::Token("a".into())
            } else {
                LLMChunk::TransportActivity
            })
        });
        let buffered = context
            .observe_answer_before_masking(Box::pin(input))
            .map(|_| Ok(LLMChunk::TransportActivity))
            .chain(stream::iter([
                Ok(LLMChunk::Token("checked".into())),
                Ok(LLMChunk::Done),
            ]));
        let result = super::consume_llm_stream_for_round(
            Box::pin(buffered),
            None,
            &CancellationToken::new(),
            "masking",
            &context,
            None,
            None,
        )
        .await;
        if text {
            assert_eq!(
                result.map_err(|failure| failure.error).unwrap().content,
                "checked"
            );
        } else {
            assert!(matches!(
                result.err().unwrap().error,
                AgentError::StreamTimeout(_)
            ));
        }
    }
}
