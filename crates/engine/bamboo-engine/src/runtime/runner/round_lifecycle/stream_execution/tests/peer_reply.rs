use super::*;
use crate::runtime::runner::session_setup::capabilities::peer_reply_fixture;

#[tokio::test]
async fn peer_reply_budget_keeps_inbound_text_and_falls_back_to_discovery_before_dispatch() {
    let _env_lock = isolate_prompt_safe_env_cache().await;
    for large in [false, true] {
        let (mut child, mut schema) = peer_reply_fixture();
        if large {
            schema
                .function
                .description
                .push_str(&" extra documentation".repeat(15_000));
        }
        let mut messages = vec![Message::system("system")];
        messages.extend(child.messages.clone());
        let original = child.messages.last().unwrap().content.clone();
        let prepared = PreparedContext::unmodified(messages, usage(0, 128));
        let mut llm = mock_llm(vec![LLMChunk::Token("Done".to_string()), LLMChunk::Done]);
        Arc::get_mut(&mut llm).unwrap().loading_mode =
            bamboo_domain::CapabilityLoadingMode::StickyFallback;
        let provider: Arc<dyn LLMProvider> = llm.clone();
        let (events, _receiver) = mpsc::channel(64);
        let id = child.id.clone();
        let (_, _, _, _, dispatch) = execute_llm_stream(
            &mut child,
            &test_config("system"),
            &provider,
            &prepared,
            &[schema],
            &LlmStreamFrame::test(
                &events,
                &CancellationToken::new(),
                &id,
                &TokenBudget::new(16_384, 2_048, Default::default()),
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            llm.ir_call_count.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(dispatch.peer_reply.is_some(), !large);
        assert!(dispatch.fallback_discovery);
        let names = llm.requested_tool_names.lock().unwrap();
        assert_eq!(names.iter().any(|name| name == "session_message"), !large);
        let body = llm.requested_responses_body.lock().unwrap();
        let text = body.as_ref().unwrap().to_string();
        assert_eq!(text.contains("query=session_message"), large);
        assert!(llm
            .requested_messages
            .lock()
            .unwrap()
            .iter()
            .any(|m| m.content.contains(&original)));
        assert_eq!(child.messages.last().unwrap().content, original);
    }
}
