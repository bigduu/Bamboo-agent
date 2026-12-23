use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, LazyLock};

use quick_cache::sync::{Cache, GuardResult};
use sha2::{Digest, Sha256};

use crate::runtime::config::{AgentLoopConfig, ImageFallbackMode};
use bamboo_agent_core::{AgentError, Message, Role};
use bamboo_compression::PreparedContext;
use bamboo_llm::LLMProvider;

use super::super::super::image_fallback::{
    apply_image_fallback_to_llm_messages_reusing, prepare_tool_images,
    resolve_bamboo_attachments_for_llm,
};

pub(super) enum ImageProjection {
    Native,
    Nonvision,
    LegacyFallback(ImageFallbackMode),
}

impl ImageProjection {
    pub(super) fn keeps_native_images(self) -> bool {
        match self {
            Self::Native => true,
            Self::LegacyFallback(ImageFallbackMode::Ocr) => !cfg!(windows),
            Self::Nonvision | Self::LegacyFallback(_) => false,
        }
    }
}

pub(super) async fn image_projection(
    config: &AgentLoopConfig,
    llm: &dyn LLMProvider,
    model_name: &str,
) -> ImageProjection {
    if !llm.supports_vision(model_name).await {
        return ImageProjection::Nonvision;
    }
    // Explicit Vision support bypasses the separately configured legacy hook.
    if let Some(fallback) = config.image_fallback.as_ref() {
        if llm.vision_support_override(model_name).await != Some(true) {
            return ImageProjection::LegacyFallback(fallback.mode);
        }
    }
    ImageProjection::Native
}

pub(super) fn has_image_parts(message: &Message) -> bool {
    message.content_parts.as_ref().is_some_and(|parts| {
        parts
            .iter()
            .any(|part| matches!(part, bamboo_domain::MessagePart::ImageUrl { .. }))
    })
}

pub(super) async fn apply_message_transforms(
    config: &AgentLoopConfig,
    prepared_context: &mut PreparedContext,
    llm: &Arc<dyn LLMProvider>,
    session_id: &str,
    model_name: &str,
) -> Result<(), AgentError> {
    apply_message_transforms_with_vision_budget(
        config,
        prepared_context,
        llm,
        session_id,
        model_name,
        true,
    )
    .await
}

pub(super) async fn apply_message_transforms_with_vision_budget(
    config: &AgentLoopConfig,
    prepared_context: &mut PreparedContext,
    llm: &Arc<dyn LLMProvider>,
    session_id: &str,
    model_name: &str,
    allow_paid_vision: bool,
) -> Result<(), AgentError> {
    if config.interrupted_resume_context {
        prepared_context.messages.retain(|message| {
            !super::super::stream_execution::is_interrupted_assistant_output(message)
        });
    }
    normalize_tool_chains(&mut prepared_context.messages, session_id);
    if prepared_context.messages.iter().any(has_image_parts) {
        let held = llm.holds_unchecked_media();
        super::super::image_request::images(held);
        if held {
            return Err(AgentError::LLMNonRetryable(
                bamboo_llm::masking::MEDIA_HOLD.into(),
            ));
        }
    }
    match image_projection(config, llm.as_ref(), model_name).await {
        ImageProjection::Nonvision => {
            let has_images = prepared_context.messages.iter().any(has_image_parts);
            if has_images && config.vision_model_resolver.is_none() {
                return Err(AgentError::LLM(
                    super::super::super::image_fallback::VISION_CONFIGURATION_ERROR.into(),
                ));
            }
            super::super::super::image_fallback::project_nonvision_images(
                &mut prepared_context.messages,
                session_id,
            );
            return Ok(());
        }
        ImageProjection::LegacyFallback(ImageFallbackMode::Vision) => {
            // Legacy Vision validates the budget before making auxiliary calls.
            prepare_tool_images(
                &mut prepared_context.messages,
                session_id,
                config.attachment_reader.as_deref(),
            )
            .await?;
            if !allow_paid_vision {
                if prepared_context.messages.iter().any(has_image_parts) {
                    return Err(AgentError::Budget(
                        "output-limit recovery cannot reserve an auxiliary vision request".into(),
                    ));
                }
                return Ok(());
            }
            return apply_image_fallback(config, prepared_context, llm).await;
        }
        ImageProjection::LegacyFallback(_) => {
            apply_image_fallback(config, prepared_context, llm).await?;
        }
        ImageProjection::Native => {}
    }
    prepare_tool_images(
        &mut prepared_context.messages,
        session_id,
        config.attachment_reader.as_deref(),
    )
    .await?;
    resolve_attachments(config, prepared_context).await
}

// Keep only fixed-size fingerprints. A restart or eviction permits a fresh
// diagnostic. This process-local cache never participates in tool recovery.
fn first_tool_gap<'a>(
    session_id: &'a str,
    kind: &'a str,
    sorted_ids: impl Iterator<Item = &'a String>,
) -> bool {
    static REPORTED: LazyLock<Cache<[u8; 32], ()>> = LazyLock::new(|| Cache::new(4096));
    let mut digest = Sha256::new();
    for part in [session_id, kind]
        .into_iter()
        .chain(sorted_ids.map(String::as_str))
    {
        digest.update(part.len().to_le_bytes());
        digest.update(part.as_bytes());
    }
    let key: [u8; 32] = digest.finalize().into();
    // Concurrent preparations of the same session must agree on the first report.
    let GuardResult::Guard(guard) = REPORTED.get_value_or_guard(&key, None) else {
        return false;
    };
    let _ = guard.insert(());
    true
}

fn normalize_tool_chains(messages: &mut Vec<Message>, session_id: &str) {
    let resolved_tool_result_ids: HashSet<String> = messages
        .iter()
        .filter(|message| matches!(message.role, Role::Tool))
        .filter_map(|message| {
            message
                .tool_call_id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_string)
        })
        .collect();

    let mut missing_calls = BTreeMap::new();
    let mut removed_assistant_tool_calls = 0usize;
    for message in messages.iter_mut() {
        if !matches!(message.role, Role::Assistant) {
            continue;
        }
        let Some(calls) = message.tool_calls.as_mut() else {
            continue;
        };
        calls.retain(|call| {
            let id = call.id.trim();
            if resolved_tool_result_ids.contains(id) {
                return true;
            }
            removed_assistant_tool_calls += 1;
            missing_calls.insert(id.to_owned(), call.function.name.clone());
            false
        });
        if calls.is_empty() {
            message.tool_calls = None;
        }
    }

    let valid_tool_call_ids: HashSet<String> = messages
        .iter()
        .filter_map(|message| message.tool_calls.as_ref())
        .flatten()
        .filter_map(|call| {
            let id = call.id.trim();
            if id.is_empty() {
                None
            } else {
                Some(id.to_string())
            }
        })
        .collect();

    let mut orphan_results = BTreeSet::new();
    let mut removed_tool_results = 0usize;
    messages.retain(|message| {
        if !matches!(message.role, Role::Tool) {
            return true;
        }
        let id = message.tool_call_id.as_deref().unwrap_or_default().trim();
        if valid_tool_call_ids.contains(id) {
            return true;
        }
        removed_tool_results += 1;
        orphan_results.insert(id.to_owned());
        false
    });

    // Orphan results may change independently as the window moves. Do not
    // re-report the same missing calls when only the orphan set changed.
    if (!missing_calls.is_empty() || !orphan_results.is_empty())
        && tracing::enabled!(tracing::Level::WARN)
    {
        if !missing_calls.is_empty() && first_tool_gap(session_id, "calls", missing_calls.keys()) {
            tracing::warn!(
                ?session_id,
                ?missing_calls,
                removed_assistant_tool_calls,
                "Sanitized malformed tool chains in prepared context"
            );
        }
        if !orphan_results.is_empty()
            && first_tool_gap(session_id, "results", orphan_results.iter())
        {
            tracing::warn!(
                ?session_id,
                ?orphan_results,
                removed_tool_results,
                "Removed orphan tool results from prepared context"
            );
        }
    }
}

async fn apply_image_fallback(
    config: &AgentLoopConfig,
    prepared_context: &mut PreparedContext,
    llm: &Arc<dyn LLMProvider>,
) -> Result<(), AgentError> {
    // Apply image fallback (placeholder / OCR / error / vision) to the prepared
    // LLM context only. This must never mutate the persisted session messages
    // (UI should still show images).
    if let Some(mut fallback) = config.image_fallback.clone() {
        let has_images = prepared_context.messages.iter().any(has_image_parts);
        let target = if has_images
            && fallback.mode == crate::ImageFallbackMode::Vision
            && config.legacy_vision_model_resolver.is_some()
        {
            Some(super::super::super::image_fallback::resolve_legacy_vision_target(config).await?)
        } else {
            None
        };
        if let Some(target) = target.as_ref() {
            fallback.vision_model = Some(target.model_name.clone());
        }
        apply_image_fallback_to_llm_messages_reusing(
            &mut prepared_context.messages,
            fallback,
            config.attachment_reader.as_deref(),
            Some(
                target
                    .as_ref()
                    .map(|target| &target.provider)
                    .unwrap_or(llm),
            ),
            // Reuse a description this request already prepared for the same
            // source. The caller clears the store whenever provider-relevant
            // source state changes, so a changed input still describes afresh.
            Some(config.vision_description_reuse.as_ref()),
            Some(config),
        )
        .await?;
    }

    Ok(())
}

async fn resolve_attachments(
    config: &AgentLoopConfig,
    prepared_context: &mut PreparedContext,
) -> Result<(), AgentError> {
    // Resolve `bamboo-attachment://...` URLs into `data:` URLs for upstream providers.
    // This must only mutate the prepared context (never the persisted session messages).
    if let Some(reader) = config.attachment_reader.as_deref() {
        resolve_bamboo_attachments_for_llm(&mut prepared_context.messages, reader).await?;
    }

    Ok(())
}

#[cfg(test)]
mod tool_gap_tests {
    use super::first_tool_gap;

    #[test]
    fn concurrent_preparations_admit_one_warning() {
        let start = std::sync::Barrier::new(8);
        let ids = ["missing".to_owned()];
        std::thread::scope(|scope| {
            let workers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        first_tool_gap("concurrent", "calls", ids.iter())
                    })
                })
                .collect();
            assert_eq!(
                workers
                    .into_iter()
                    .map(|w| w.join().unwrap())
                    .filter(|first| *first)
                    .count(),
                1
            );
        });
    }
}

#[cfg(test)]
mod vision_tests {
    use super::*;
    struct SwitchingProvider;
    #[async_trait::async_trait]
    impl LLMProvider for SwitchingProvider {
        async fn vision_support_override(&self, model: &str) -> Option<bool> {
            match model {
                "image" => Some(true),
                "text" => Some(false),
                _ => None,
            }
        }
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_domain::ToolSchema],
            _: Option<u32>,
            model: &str,
        ) -> bamboo_llm::provider::Result<bamboo_llm::LLMStream> {
            assert_eq!(model, "overflow-vision");
            Ok(Box::pin(futures::stream::iter([Ok(
                bamboo_llm::LLMChunk::Token("retained image description".into()),
            )])))
        }
    }

    #[tokio::test]
    async fn tool_image_overflow_preserves_attachment_reference_on_native_and_legacy_vision() {
        use bamboo_agent_core::storage::{AttachmentReader, Storage};
        use bamboo_agent_core::Session;
        use bamboo_domain::{FunctionCall, ImageUrlRef, MessagePart, ToolCall, ToolResultImage};

        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(
            bamboo_storage::SessionStoreV2::new(directory.path().to_path_buf())
                .await
                .unwrap(),
        );
        let mut session = Session::new("tool-image-overflow", "vision");
        store.save_session(&session).await.unwrap();
        let png = [
            b"\x89PNG\r\n\x1a\n".as_slice(),
            b"fixture image bytes ".repeat(10).as_slice(),
        ]
        .concat();
        let encoded = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &png);
        let (_, reference) = store
            .write_image_attachment(&session, &encoded, Some("image/png"))
            .await
            .unwrap();
        let call_id = "screenshots";
        session.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: call_id.into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "screenshot".into(),
                    arguments: "{}".into(),
                },
            }]),
        ));
        let remaining = reference.len() + 1;
        let mut tool_result = Message::tool_result_with_images(
            call_id,
            "original tool output",
            true,
            vec![ToolResultImage {
                mime_type: "image/png".into(),
                data: "A".repeat(
                    bamboo_llm::MAX_TOOL_IMAGE_URL_BYTES
                        - "data:image/png;base64,".len()
                        - remaining,
                ),
            }],
        );
        tool_result.content_parts.as_mut().unwrap().insert(
            0,
            MessagePart::ImageUrl {
                image_url: ImageUrlRef {
                    url: reference.clone(),
                    detail: None,
                },
            },
        );
        session.add_message(tool_result);
        assert!(bamboo_llm::validate_tool_image_budget(session.messages.iter()).is_ok());

        let attachment_reader: Arc<dyn AttachmentReader> = store;
        let config = AgentLoopConfig {
            attachment_reader: Some(attachment_reader.clone()),
            image_fallback: Some(crate::runtime::config::ImageFallbackConfig {
                mode: ImageFallbackMode::Vision,
                vision_model: Some("overflow-vision".into()),
            }),
            ..Default::default()
        };
        let llm: Arc<dyn LLMProvider> = Arc::new(SwitchingProvider);
        for (model, expected_vision_call) in [("image", false), ("old", true)] {
            let mut prepared = PreparedContext {
                messages: session.messages.clone(),
                token_usage: bamboo_domain::TokenUsageBreakdown {
                    system_tokens: 0,
                    summary_tokens: 0,
                    window_tokens: 0,
                    total_tokens: 0,
                    budget_limit: 1000,
                },
                truncation_occurred: false,
                segments_removed: 0,
                compressed_message_ids: vec![],
                prompt_cached_tool_outputs: 0,
                prompt_cached_tool_tokens_saved: 0,
            };
            apply_message_transforms(&config, &mut prepared, &llm, &session.id, model)
                .await
                .unwrap();
            let result = prepared.messages.last().unwrap();
            assert_eq!(result.tool_call_id.as_deref(), Some(call_id));
            assert!(result.content.contains("original tool output"));
            assert!(result.content.contains(&reference));
            assert_eq!(
                result.content.contains("retained image description"),
                expected_vision_call,
            );
            let count = result.content_parts.as_ref().map_or(0, Vec::len);
            assert_eq!(count, usize::from(!expected_vision_call));
            assert!(bamboo_llm::validate_tool_image_budget(prepared.messages.iter()).is_ok());
        }
        let reader = super::super::super::super::image_fallback::image_reference_reader(
            &session,
            Some(attachment_reader),
        );
        assert_eq!(reader(reference).await.unwrap(), png);
        assert_eq!(
            session.messages.last().unwrap().content,
            "original tool output"
        );
        assert_eq!(
            session
                .messages
                .last()
                .unwrap()
                .content_parts
                .as_ref()
                .unwrap()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn vision_model_switch_preserves_history_and_true_bypasses_legacy_fallback() {
        let image = Message::user_with_parts(
            "image",
            vec![bamboo_domain::MessagePart::ImageUrl {
                image_url: bamboo_domain::ImageUrlRef {
                    url: "data:image/png;base64,AAAA".into(),
                    detail: None,
                },
            }],
        );
        let prepared = || PreparedContext {
            messages: vec![image.clone()],
            token_usage: bamboo_domain::TokenUsageBreakdown {
                system_tokens: 0,
                summary_tokens: 0,
                window_tokens: 0,
                total_tokens: 0,
                budget_limit: 1000,
            },
            truncation_occurred: false,
            segments_removed: 0,
            compressed_message_ids: vec![],
            prompt_cached_tool_outputs: 0,
            prompt_cached_tool_tokens_saved: 0,
        };
        let config = AgentLoopConfig {
            image_fallback: Some(crate::runtime::config::ImageFallbackConfig {
                mode: crate::runtime::config::ImageFallbackMode::Placeholder,
                vision_model: None,
            }),
            vision_model_resolver: Some(Arc::new(|| {
                panic!("reference preparation must not resolve or call a Vision provider")
            })),
            ..Default::default()
        };
        let llm: Arc<dyn LLMProvider> = Arc::new(SwitchingProvider);
        let mut messages = prepared();
        apply_message_transforms(&config, &mut messages, &llm, "switch", "image")
            .await
            .unwrap();
        assert!(messages.messages[0].content_parts.is_some());
        let original = serde_json::to_vec(&image).unwrap();
        apply_message_transforms(&config, &mut messages, &llm, "switch", "text")
            .await
            .unwrap();
        assert!(messages.messages[0].content_parts.is_none());
        assert!(messages.messages[0]
            .content
            .contains("bamboo-image://switch/"));
        assert!(messages.messages[0].content.contains("not inspected"));
        assert_eq!(serde_json::to_vec(&image).unwrap(), original);
        let mut messages = prepared();
        apply_message_transforms(&config, &mut messages, &llm, "switch", "image")
            .await
            .unwrap();
        assert!(messages.messages[0].content_parts.is_some());
        assert!(llm.supports_vision("old").await);
        let mut default_on = prepared();
        apply_message_transforms(
            &AgentLoopConfig::default(),
            &mut default_on,
            &llm,
            "switch",
            "old",
        )
        .await
        .unwrap();
        assert!(
            default_on.messages[0].content_parts.is_some(),
            "missing capability defaults to supported image transport"
        );
        let mut legacy = prepared();
        apply_message_transforms(&config, &mut legacy, &llm, "switch", "old")
            .await
            .unwrap();
        assert!(
            legacy.messages[0].content_parts.is_none(),
            "inherited model retains existing fallback"
        );
    }
}
