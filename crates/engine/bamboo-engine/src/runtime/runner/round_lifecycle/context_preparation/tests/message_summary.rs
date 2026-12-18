use super::super::{
    force_overflow_context_recovery, maybe_apply_summary_context_compression_with_budget,
    AgentError,
};
use super::*;
use crate::runtime::config::AuxiliaryModelConfig;
use bamboo_domain::{ProviderModelRef, ReasoningEffort};
use bamboo_llm::prompt_ir::PromptIR;
use bamboo_llm::provider::{
    LLMRequestOptions, ProviderVisibleToolFootprint, ProviderVisibleToolSegment,
    ProviderVisibleToolSegmentKind,
};
use bamboo_llm::ResolvedModel;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

fn message_summary_session() -> Session {
    let mut session = Session::new("message-summary-1827", "test-model");
    session.token_budget = Some(TokenBudget::with_safety_margin(
        32_000,
        1_000,
        BudgetStrategy::default(),
        0,
    ));
    session.add_message(Message::system("System instructions"));
    session.add_message(Message::user("OLDER_USER_PROSE: keep the chosen design"));
    let mut assistant = Message::assistant(
        "ASSISTANT_WITH_CALL_PROSE: checking the implementation",
        Some(vec![ToolCall {
            id: "private-tool-call".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "PRIVATE_TOOL_NAME".into(),
                arguments: "{\"path\":\"PRIVATE_TOOL_ARGUMENT\"}".into(),
            },
        }]),
    );
    assistant.reasoning = Some("PRIVATE_REASONING".into());
    assistant.reasoning_signature = Some("PRIVATE_SIGNATURE".into());
    assistant.metadata = Some(serde_json::json!({"source":"PRIVATE_METADATA"}));
    session.add_message(assistant);
    session.add_message(Message::tool_result(
        "private-tool-call",
        "PRIVATE_TOOL_RESULT",
    ));
    session.add_message(Message::assistant(
        "RECENT_ASSISTANT_PROSE: the change is verified",
        None,
    ));
    session.add_message(Message::user(
        "CURRENT_USER_REQUEST: continue with the next step",
    ));
    session.force_manual_compression = Some(String::new());
    session.metadata.insert(
        "responses.previous_response_id".into(),
        "old-provider-continuation".into(),
    );
    session
}

fn message_summary_config(provider: Arc<dyn LLMProvider>) -> AgentLoopConfig {
    let mut config = bounded_compression_config(provider);
    config.context_management.strategy = ContextManagementStrategy::MessageSummary;
    config
}

fn automatic_message_summary_session() -> Session {
    let mut session = message_summary_session();
    session.force_manual_compression = None;
    session
        .messages
        .iter_mut()
        .find(|message| message.role == Role::Tool)
        .unwrap()
        .content = "tool output ".repeat(14_000);
    session
}

const BACKGROUND_SUMMARY: &str = "The prior design was verified.";

struct GatedBackgroundSummary {
    requests: Mutex<Vec<Vec<Message>>>,
    started: tokio::sync::Notify,
    dropped: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
    output: String,
}

impl Default for GatedBackgroundSummary {
    fn default() -> Self {
        Self {
            requests: Mutex::default(),
            started: tokio::sync::Notify::new(),
            dropped: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
            output: BACKGROUND_SUMMARY.into(),
        }
    }
}

#[async_trait::async_trait]
impl LLMProvider for GatedBackgroundSummary {
    async fn chat_stream(
        &self,
        messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        struct NotifyOnDrop<'a>(&'a tokio::sync::Notify);
        impl Drop for NotifyOnDrop<'_> {
            fn drop(&mut self) {
                self.0.notify_one();
            }
        }
        self.requests.lock().unwrap().push(messages.to_vec());
        if !messages
            .iter()
            .any(|message| message.content.contains("final reduce stage"))
        {
            let _notify = NotifyOnDrop(&self.dropped);
            self.started.notify_one();
            self.release.acquire().await.unwrap().forget();
        }
        Ok(Box::pin(stream::iter([
            Ok(LLMChunk::Token(self.output.clone())),
            Ok(LLMChunk::Done),
        ])))
    }
}

async fn wait_for_background_result(
    jobs: &crate::runtime::context_compaction::BackgroundMessageSummaries,
    session: &Session,
) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !jobs.result_ready(&session.id) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("background summary did not finish");
}

#[tokio::test]
async fn background_message_summary_keeps_rounds_running_and_commits_only_its_prefix() {
    use crate::runtime::runner::round_lifecycle::execute_llm_round;
    use std::time::Duration;

    let summary = Arc::new(GatedBackgroundSummary::default());
    let mut config = message_summary_config(summary.clone());
    let jobs = crate::runtime::context_compaction::BackgroundMessageSummaries::default();
    let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
    config.background_message_summaries = Some(jobs.clone());
    config.persistence = Some(persistence.clone());
    let (llm, main_requests) = prompt_capture_llm();
    let (events, mut received) = mpsc::channel(64);
    let mut session = message_summary_session();
    session.messages[1] = bamboo_domain::SessionMessageEnvelope::user_input(
        &session.id,
        format!(
            "OLDER_USER_PROSE: keep PROOF-742 {}",
            " earlier design evidence".repeat(200)
        ),
    )
    .to_provider_message()
    .unwrap();
    let prefix_len = session.messages.len();
    let original_prefix = serde_json::to_value(&session.messages).unwrap();
    let cancel = CancellationToken::new();
    let id = session.id.clone();

    // This models the low-usage advisory flag from a completed compact_context
    // call. The provider cannot finish summarizing until the test releases it.
    tokio::time::timeout(
        Duration::from_secs(5),
        execute_llm_round(
            &mut session,
            &config,
            &llm,
            &events,
            &cancel,
            &id,
            "test-model",
            &[],
            None,
            None,
            None,
        ),
    )
    .await
    .expect("the main round waited for background compression")
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), summary.started.notified())
        .await
        .expect("the compression model did not receive the checkpoint");
    let AgentEvent::TokenBudgetUpdated { usage } = received.try_recv().unwrap() else {
        panic!("publish context pressure before starting the background summary");
    };
    let pressure = usage.context_pressure.expect("preflight pressure");
    assert_eq!(
        usage.total_tokens, 0,
        "the request has its own budget update"
    );
    assert!(pressure.estimated_input_tokens > 0);
    assert_eq!(main_requests.lock().unwrap().len(), 1);
    assert!(session.compression_events.is_empty());
    assert!(session.force_manual_compression.is_none());

    session.add_message(
        bamboo_domain::SessionMessageEnvelope::user_input(
            &session.id,
            "New user message after the checkpoint SUFFIX-731",
        )
        .to_provider_message()
        .unwrap(),
    );
    session.add_message(Message::assistant(
        "New tool call after the checkpoint",
        Some(vec![ToolCall {
            id: "later-call".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "later_tool".into(),
                arguments: "{}".into(),
            },
        }]),
    ));
    session.add_message(Message::tool_result("later-call", "New raw tool result"));
    let suffix = serde_json::to_value(&session.messages[prefix_len..]).unwrap();

    // A fresh run uses the Host's same pending-job registry. The foreground
    // request still sees the original context while the worker is pending.
    let cancel = CancellationToken::new();
    let mut config = message_summary_config(summary.clone());
    config.background_message_summaries = Some(jobs.clone());
    config.persistence = Some(persistence);
    tokio::time::timeout(
        Duration::from_secs(5),
        execute_llm_round(
            &mut session,
            &config,
            &llm,
            &events,
            &cancel,
            &id,
            "test-model",
            &[],
            None,
            None,
            None,
        ),
    )
    .await
    .expect("a later main round waited for the same background job")
    .unwrap();
    assert_eq!(summary.requests.lock().unwrap().len(), 1);
    assert!(session.compression_events.is_empty());
    assert!(checkpoints
        .lock()
        .unwrap()
        .iter()
        .all(|state| state.compression_events.is_empty()));

    summary.release.add_permits(1);
    wait_for_background_result(&jobs, &session).await;
    execute_llm_round(
        &mut session,
        &config,
        &llm,
        &events,
        &cancel,
        &id,
        "test-model",
        &[],
        None,
        None,
        None,
    )
    .await
    .unwrap();
    let summary_requests = summary.requests.lock().unwrap();
    assert_eq!(summary_requests.len(), 2, "one map/reduce pass");
    assert!(summary_requests.iter().flatten().all(|message| {
        !message
            .content
            .contains("New user message after the checkpoint")
            && !message.content.contains("New raw tool result")
    }));
    drop(summary_requests);
    assert_eq!(session.compression_events.len(), 1);
    assert_eq!(
        session.compression_events[0].message_summary_prefix_len,
        Some(prefix_len)
    );
    let parts = &session.compression_events[0].summary_parts;
    assert_eq!(parts.len(), 1);
    assert!(!parts[0].reused);
    assert!(session.messages[..prefix_len]
        .iter()
        .any(|m| m.id == parts[0].first));
    assert!(session.messages[..prefix_len]
        .iter()
        .any(|m| m.id == parts[0].last));
    let saved = &session.conversation_summary.as_ref().unwrap().content;
    assert!(saved.starts_with(BACKGROUND_SUMMARY));
    assert!(saved.contains("PROOF-742") && !saved.contains("SUFFIX-731"));
    let event = &session.compression_events[0];
    let projection = event.projection.unwrap();
    assert!(projection.before > projection.after);
    let quality = event.quality.as_ref().unwrap();
    assert_eq!(
        (quality.sources, quality.recovered, quality.missing),
        (1, 1, 0)
    );
    assert_eq!(
        session.compression_events[0].actual_summary_tokens,
        bamboo_compression::TokenCounter::count_text(
            &bamboo_compression::TiktokenTokenCounter::default(),
            saved
        )
    );
    assert!(
        !session.messages[prefix_len - 1].compressed,
        "the checkpoint's user anchor stays active"
    );
    assert_eq!(
        serde_json::to_value(&session.messages[prefix_len..]).unwrap(),
        suffix
    );
    let mut raw = session.messages[..prefix_len].to_vec();
    for message in &mut raw {
        message.compressed = false;
        message.compressed_by_event_id = None;
    }
    assert_eq!(serde_json::to_value(raw).unwrap(), original_prefix);
    let captured = main_requests.lock().unwrap();
    assert_eq!(captured.len(), 3);
    assert!(captured[1]
        .iter()
        .any(|message| message.content.contains("OLDER_USER_PROSE")));
    assert!(captured[2]
        .iter()
        .any(|message| message.content.contains(BACKGROUND_SUMMARY)));
    assert!(captured[2]
        .iter()
        .any(|message| message.content == "New raw tool result"));
    assert!(!captured[2]
        .iter()
        .any(|message| message.content.contains("OLDER_USER_PROSE")));
    assert_summary_receipt(received, &session);
}

fn assert_summary_receipt(
    mut received: tokio::sync::mpsc::Receiver<AgentEvent>,
    session: &Session,
) {
    let receipts = std::iter::from_fn(|| received.try_recv().ok())
        .filter(|event| matches!(event, AgentEvent::ContextSummarized { .. }))
        .collect::<Vec<_>>();
    assert_eq!(receipts.len(), 1);
    let wire = serde_json::to_value(&receipts[0]).unwrap();
    assert_eq!(wire["type"], "context_summarized");
    assert_eq!(
        wire["summary"], "",
        "progress must not include summary text"
    );
    let committed = session.compression_events.last().unwrap();
    assert_eq!(wire["messages_summarized"], committed.messages_compressed);
    assert_eq!(wire["usage_before_percent"], committed.usage_before_percent);
    assert_eq!(wire["usage_after_percent"], committed.usage_after_percent);
    assert_eq!(
        wire["trigger_type"],
        match committed.trigger_type {
            CompressionTriggerType::Auto => "auto",
            CompressionTriggerType::Manual => "manual",
            CompressionTriggerType::CriticalOverflow => "critical",
        }
    );
    assert!(wire["tokens_saved"].is_u64());
}

#[tokio::test]
async fn background_message_summary_reuses_only_completed_maps_after_restart() {
    use bamboo_domain::storage::Storage;
    let home = tempfile::tempdir().unwrap();
    let original = automatic_message_summary_session();
    for expected in [2, 1] {
        let store = Arc::new(
            bamboo_storage::SessionStoreV2::new(home.path().into())
                .await
                .unwrap(),
        );
        if expected == 2 {
            store.save_session(&original).await.unwrap();
        }
        let mut session = store.load_session(&original.id).await.unwrap().unwrap();
        // Root budgets are resolved afresh at run startup and omitted on load.
        session.token_budget = original.token_budget.clone();
        let summary = Arc::new(GatedBackgroundSummary::default());
        summary.release.add_permits(1);
        let mut config = message_summary_config(summary.clone());
        config.storage = Some(store.clone());
        let provider = summary.clone();
        config.auxiliary_model_resolver = Some(Arc::new(move || AuxiliaryModelConfig {
            summarization_model_name: Some("summary-model-763".into()),
            summarization_model_provider: Some(provider.clone()),
            summarization_route_digest: Some([42; 32]),
            ..Default::default()
        }));
        let jobs = crate::runtime::context_compaction::BackgroundMessageSummaries::default();
        config.background_message_summaries = Some(jobs.clone());
        config.persistence = Some(RetrievalCheckpointPersistence::succeeding().0);
        prepare_round_context(
            &mut session,
            &config,
            "test-model",
            &original.id,
            &[],
            &noop_llm(),
            None,
        )
        .await
        .unwrap();
        wait_for_background_result(&jobs, &session).await;
        let saved = store.load_session(&session.id).await.unwrap().unwrap();
        assert!(saved.compression_events.is_empty());
        assert!(saved.conversation_summary.is_none());
        let requests = summary.requests.lock().unwrap();
        assert_eq!(requests.len(), expected);
        assert!(requests
            .last()
            .unwrap()
            .iter()
            .any(|m| m.content.contains("final reduce stage")));
        assert!(!requests
            .iter()
            .flatten()
            .any(|m| m.content.contains("PRIVATE_TOOL_RESULT")));
    }
}

#[tokio::test]
async fn background_message_summary_discards_a_rewritten_prefix() {
    let summary = Arc::new(GatedBackgroundSummary::default());
    let mut config = message_summary_config(summary.clone());
    let jobs = crate::runtime::context_compaction::BackgroundMessageSummaries::default();
    config.background_message_summaries = Some(jobs.clone());
    let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
    config.persistence = Some(persistence);
    let mut session = automatic_message_summary_session();
    let id = session.id.clone();
    let llm = noop_llm();
    prepare_round_context(&mut session, &config, "test-model", &id, &[], &llm, None)
        .await
        .unwrap();

    session.messages[1].never_compress = true;
    session.add_message(Message::user("Later request"));
    let before = archive_state(&session);
    summary.release.add_permits(1);
    wait_for_background_result(&jobs, &session).await;
    prepare_round_context(&mut session, &config, "test-model", &id, &[], &llm, None)
        .await
        .unwrap();
    assert_eq!(archive_state(&session), before);
    assert!(session.conversation_summary.is_none());
    assert!(session.compression_events.is_empty());
    assert!(checkpoints
        .lock()
        .unwrap()
        .iter()
        .all(|state| state.compression_events.is_empty()));
    assert_eq!(
        summary.requests.lock().unwrap().len(),
        2,
        "one map/reduce pass"
    );
}

#[tokio::test]
async fn stopping_the_originating_run_cancels_background_message_summary() {
    use std::time::Duration;

    let summary = Arc::new(GatedBackgroundSummary::default());
    let mut config = message_summary_config(summary.clone());
    config.background_message_summaries = Some(Default::default());
    config.persistence = Some(RetrievalCheckpointPersistence::succeeding().0);
    let mut session = message_summary_session();
    let id = session.id.clone();
    let archive = archive_state(&session);
    let llm = noop_llm();
    let (events, _received) = mpsc::channel(32);
    let cancel = CancellationToken::new();
    prepare_round_context(
        &mut session,
        &config,
        "test-model",
        &id,
        &[],
        &llm,
        Some((&events, &cancel)),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), summary.started.notified())
        .await
        .unwrap();
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), summary.dropped.notified())
        .await
        .expect("the auxiliary provider call outlived its cancelled turn");

    prepare_round_context(&mut session, &config, "test-model", &id, &[], &llm, None)
        .await
        .unwrap();
    assert_eq!(archive_state(&session), archive);
    assert!(session.compression_events.is_empty());
    assert!(session.conversation_summary.is_none());
    assert_eq!(summary.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn background_message_summary_yields_to_blocking_recovery_without_headroom() {
    use std::time::Duration;

    let summary = Arc::new(GatedBackgroundSummary::default());
    let mut config = message_summary_config(summary.clone());
    config.background_message_summaries = Some(Default::default());
    config.persistence = Some(RetrievalCheckpointPersistence::succeeding().0);
    let mut session = message_summary_session();
    let id = session.id.clone();
    let llm = noop_llm();
    prepare_round_context(&mut session, &config, "test-model", &id, &[], &llm, None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), summary.started.notified())
        .await
        .unwrap();
    // A completed tool result exhausts the measured input budget. It must be
    // included in the blocking recovery, outside the original checkpoint.
    let mut call = session.messages[2].tool_calls.as_ref().unwrap()[0].clone();
    call.id = "overflow-call".into();
    session.add_message(Message::assistant("Later investigation", Some(vec![call])));
    session.add_message(Message::tool_result(
        "overflow-call",
        "detail ".repeat(35_000),
    ));
    {
        let prepare =
            prepare_round_context(&mut session, &config, "test-model", &id, &[], &llm, None);
        tokio::pin!(prepare);
        tokio::select! {
            outcome = &mut prepare => panic!("hard pressure did not block for recovery: {outcome:?}"),
            started = tokio::time::timeout(Duration::from_secs(5), summary.started.notified()) => {
                started.expect("no summary request from the blocking recovery");
            }
        }
        tokio::time::timeout(Duration::from_secs(5), summary.dropped.notified())
            .await
            .expect("the old background provider request was not dropped");
        summary.release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(5), &mut prepare)
            .await
            .expect("the blocking summary did not finish")
            .unwrap();
    }
    assert_eq!(
        summary.requests.lock().unwrap().len(),
        3,
        "one cancelled map and one complete pass"
    );
    assert_eq!(session.compression_events.len(), 1);
    assert!(session.compression_events[0]
        .message_summary_prefix_len
        .is_none());
    assert!(session.messages.last().unwrap().compressed);
}

const COMPLETED_SUMMARY: &str = "A compact statement of the retained decisions.";

struct OversizedCompletedSummary {
    requests: Arc<AtomicUsize>,
    oversized: std::sync::atomic::AtomicBool,
    last_effort: Mutex<Option<ReasoningEffort>>,
}

#[async_trait::async_trait]
impl LLMProvider for OversizedCompletedSummary {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        let summary = if self.oversized.load(Ordering::Relaxed) {
            " evidence".repeat(12_000)
        } else {
            COMPLETED_SUMMARY.to_owned()
        };
        Ok(Box::pin(stream::iter([
            Ok(LLMChunk::Token(summary)),
            Ok(LLMChunk::Done),
        ])))
    }

    async fn chat_stream_with_options(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        *self.last_effort.lock().unwrap() = options.and_then(|options| options.reasoning_effort);
        self.chat_stream(messages, tools, max_output_tokens, model)
            .await
    }
}

#[derive(Default)]
struct OversizedSummaryProjection {
    context_to_reject: Option<String>,
}

#[async_trait::async_trait]
impl LLMProvider for OversizedSummaryProjection {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        panic!("round preparation should not dispatch the main request");
    }

    async fn provider_visible_tool_footprint(
        &self,
        ir: &PromptIR,
        tools: &[ToolSchema],
        _model: &str,
        _required_tool: Option<&str>,
    ) -> bamboo_llm::provider::Result<ProviderVisibleToolFootprint> {
        let smaller_projection = tools
            .iter()
            .any(|tool| tool.function.description == "Compact document lookup");
        if !smaller_projection
            && contains_completed_summary(ir)
            && self
                .context_to_reject
                .as_deref()
                .is_none_or(|context| prompt_contains(ir, context))
        {
            return Ok(ProviderVisibleToolFootprint {
                segments: vec![ProviderVisibleToolSegment {
                    kind: ProviderVisibleToolSegmentKind::InitialFullDefinition,
                    serialized: serde_json::json!([{
                        "name": "provider_visible_fixture",
                        "description": "retained provider schema detail ".repeat(12_000),
                    }])
                    .to_string(),
                }],
            });
        }
        Ok(ProviderVisibleToolFootprint::default())
    }
}

fn contains_completed_summary(ir: &PromptIR) -> bool {
    prompt_contains(ir, COMPLETED_SUMMARY)
}

fn prompt_contains(ir: &PromptIR, text: &str) -> bool {
    ir.system_text.contains(text)
        || ir
            .segments
            .iter()
            .flat_map(|segment| &segment.messages)
            .any(|message| message.content.contains(text))
}

struct SwitchingSummary {
    on_replacement: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl LLMProvider for SwitchingSummary {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        self.on_replacement.store(true, Ordering::SeqCst);
        Ok(Box::pin(stream::iter([
            Ok(LLMChunk::Token(COMPLETED_SUMMARY.into())),
            Ok(LLMChunk::Done),
        ])))
    }
}

struct SummaryProjectionRoute {
    on_replacement: Arc<AtomicBool>,
    restore_original: bool,
    oversized: bool,
    finalized_requests: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl LLMProvider for SummaryProjectionRoute {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        panic!("round preparation should not dispatch the main request");
    }

    async fn provider_visible_tool_footprint(
        &self,
        ir: &PromptIR,
        tools: &[ToolSchema],
        model: &str,
        required_tool: Option<&str>,
    ) -> bamboo_llm::provider::Result<ProviderVisibleToolFootprint> {
        if contains_completed_summary(ir) {
            assert!(self.on_replacement.load(Ordering::SeqCst));
            self.finalized_requests.fetch_add(1, Ordering::SeqCst);
            if self.restore_original {
                self.on_replacement.store(false, Ordering::SeqCst);
            }
        }
        if self.oversized {
            OversizedSummaryProjection::default()
                .provider_visible_tool_footprint(ir, tools, model, required_tool)
                .await
        } else {
            Ok(ProviderVisibleToolFootprint::default())
        }
    }
}

struct LiveSummaryProjectionRoute {
    on_replacement: Arc<AtomicBool>,
    original: Arc<dyn LLMProvider>,
    replacement: Arc<dyn LLMProvider>,
}

impl LiveSummaryProjectionRoute {
    fn current(&self) -> &Arc<dyn LLMProvider> {
        if self.on_replacement.load(Ordering::SeqCst) {
            &self.replacement
        } else {
            &self.original
        }
    }
}

#[async_trait::async_trait]
impl LLMProvider for LiveSummaryProjectionRoute {
    fn queued_provider_snapshot(
        &self,
    ) -> bamboo_llm::provider::Result<Option<Arc<dyn LLMProvider>>> {
        Ok(Some(self.current().clone()))
    }

    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        panic!("round preparation should not dispatch the main request");
    }

    async fn provider_visible_tool_footprint(
        &self,
        ir: &PromptIR,
        tools: &[ToolSchema],
        model: &str,
        required_tool: Option<&str>,
    ) -> bamboo_llm::provider::Result<ProviderVisibleToolFootprint> {
        self.current()
            .provider_visible_tool_footprint(ir, tools, model, required_tool)
            .await
    }
}

#[tokio::test]
async fn late_automatic_summary_projection_uses_the_bound_primary_route() {
    use super::super::super::maybe_apply_mid_turn_context_compression;

    for restore_original in [true, false] {
        let on_replacement = Arc::new(AtomicBool::new(false));
        let original_requests = Arc::new(AtomicUsize::new(0));
        let replacement_requests = Arc::new(AtomicUsize::new(0));
        let llm: Arc<dyn LLMProvider> = Arc::new(LiveSummaryProjectionRoute {
            on_replacement: on_replacement.clone(),
            original: Arc::new(SummaryProjectionRoute {
                on_replacement: on_replacement.clone(),
                restore_original,
                oversized: false,
                finalized_requests: original_requests.clone(),
            }),
            replacement: Arc::new(SummaryProjectionRoute {
                on_replacement: on_replacement.clone(),
                restore_original,
                oversized: true,
                finalized_requests: replacement_requests.clone(),
            }),
        });
        let config = message_summary_config(Arc::new(SwitchingSummary { on_replacement }));
        let mut session = automatic_message_summary_session();
        let before = archive_state(&session);
        let (events, mut received) = mpsc::channel(32);
        let applied = maybe_apply_mid_turn_context_compression(
            &mut session,
            &config,
            &llm,
            &events,
            "message-summary-1827",
            "test-model",
            &[],
        )
        .await
        .unwrap();

        assert_eq!(
            applied, restore_original,
            "apply only on the bound live route"
        );
        assert_eq!(original_requests.load(Ordering::SeqCst), 1);
        assert_eq!(replacement_requests.load(Ordering::SeqCst), 0);
        if restore_original {
            assert_eq!(session.compression_events.len(), 1);
        } else {
            assert_eq!(archive_state(&session), before);
            assert!(session.conversation_summary.is_none());
            assert!(
                std::iter::from_fn(|| received.try_recv().ok()).any(|event| matches!(
                    event,
                    AgentEvent::ContextCompressionStatus {status, .. }
                        if status == "cancelled_primary_route_changed"
                ))
            );
        }
    }
}

#[tokio::test]
async fn automatic_summary_rejected_by_the_complete_provider_request_is_not_repeated() {
    use super::super::super::maybe_apply_mid_turn_context_compression;

    use tracing::instrument::WithSubscriber;
    let logs = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(logs.reopen().unwrap())
        .finish();
    let requests = Arc::new(AtomicUsize::new(0));
    let config = message_summary_config(Arc::new(OversizedCompletedSummary {
        requests: requests.clone(),
        oversized: std::sync::atomic::AtomicBool::new(false),
        last_effort: Mutex::new(None),
    }));
    let llm: Arc<dyn LLMProvider> = Arc::new(OversizedSummaryProjection::default());
    let original_tools = [ToolSchema {
        schema_type: "function".into(),
        function: FunctionSchema {
            name: "document_lookup".into(),
            description: "Extended document lookup".into(),
            parameters: serde_json::json!({"type":"object","properties":{}}),
        },
    }];
    let mut session = automatic_message_summary_session();
    let before = archive_state(&session);
    let (events, mut received) = mpsc::channel(32);
    assert!(!maybe_apply_mid_turn_context_compression(
        &mut session,
        &config,
        &llm,
        &events,
        "message-summary-1827",
        "test-model",
        &original_tools,
    )
    .with_subscriber(subscriber)
    .await
    .unwrap());
    assert!(
        std::iter::from_fn(|| received.try_recv().ok()).any(|event| matches!(
            event,
            AgentEvent::ContextCompressionStatus { phase, status }
                if phase == "mid-turn"
                    && status.starts_with("failed_postcondition:provider request exceeds target (projected=")
                    && status.contains(", target=")
        )),
        "the finalized summary must reach the complete provider request rejection",
    );
    let log = std::fs::read_to_string(logs.path()).unwrap();
    let warning = log
        .lines()
        .find(|line| line.contains("Summary leaves the complete provider request"))
        .unwrap();
    let tokens = |key: &str| -> u32 {
        warning
            .split_whitespace()
            .filter_map(|item| item.split_once('='))
            .find(|(name, _)| *name == key)
            .unwrap()
            .1
            .parse()
            .unwrap()
    };
    assert!(tokens("planned_retained_tokens") > 0);
    assert!(tokens("planned_input_tokens") > tokens("planned_retained_tokens"));
    assert!(tokens("planned_input_tokens") <= tokens("target_tokens"));
    assert!(tokens("actual_summary_tokens") > 0);
    assert!(tokens("tool_schema_input_tokens") > tokens("target_tokens"));
    assert_eq!(
        tokens("projected_tokens"),
        tokens("message_input_tokens")
            + tokens("tool_schema_input_tokens")
            + tokens("late_bound_tool_tokens")
    );
    for private in [
        &session.id[..],
        COMPLETED_SUMMARY,
        "PRIVATE_REASONING",
        "provider_visible_fixture",
    ] {
        assert!(!warning.contains(private));
    }
    let first_requests = requests.load(Ordering::Relaxed);
    assert!(first_requests > 0);

    session
        .model_context_state
        .get_or_insert_with(Default::default)
        .advance_state_revision();
    let cancel = CancellationToken::new();
    prepare_round_context(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &original_tools,
        &llm,
        Some((&events, &cancel)),
    )
    .await
    .unwrap();
    assert_eq!(archive_state(&session), before);
    assert!(session.conversation_summary.is_none());
    assert!(session.compression_events.is_empty());
    assert_eq!(
        requests.load(Ordering::Relaxed),
        first_requests,
        "preparing the same rejected candidate must not dispatch another summary",
    );
    assert!(
        std::iter::from_fn(|| received.try_recv().ok()).any(|event| matches!(
            event,
            AgentEvent::ContextCompressionStatus { phase, status }
                if phase == "pre-turn" && status == "deferred_no_progress"
        ))
    );

    let budget = session.token_budget.clone().unwrap();
    let manual = maybe_apply_summary_context_compression_with_budget(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &original_tools,
        &llm,
        &budget,
        None,
        "manual",
        Some(CompressionTriggerType::Manual),
        None,
        None,
        &super::super::RoundSummaryDeadline::new(),
    )
    .await;
    assert!(matches!(
        manual,
        Err(AgentError::ContextSummaryTarget { .. })
    ));
    let manual_requests = requests.load(Ordering::Relaxed);
    assert!(manual_requests > first_requests);
    assert!(!force_overflow_context_recovery(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &original_tools,
        &llm,
        None,
    )
    .await
    .unwrap());
    let overflow_requests = requests.load(Ordering::Relaxed);
    assert!(overflow_requests > manual_requests);
    assert_eq!(archive_state(&session), before);
    assert!(session.conversation_summary.is_none());

    let new_route: Arc<dyn LLMProvider> = Arc::new(OversizedSummaryProjection::default());
    assert!(!maybe_apply_mid_turn_context_compression(
        &mut session,
        &config,
        &new_route,
        &events,
        "message-summary-1827",
        "test-model",
        &original_tools,
    )
    .await
    .unwrap());
    let new_route_requests = requests.load(Ordering::Relaxed);
    assert!(new_route_requests > overflow_requests);
    assert_eq!(archive_state(&session), before);

    let mut changed_tools = original_tools.clone();
    changed_tools[0].function.description = "Compact document lookup".into();
    prepare_round_context(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &changed_tools,
        &new_route,
        Some((&events, &cancel)),
    )
    .await
    .unwrap();
    assert!(requests.load(Ordering::Relaxed) > new_route_requests);
    assert_eq!(session.compression_events.len(), 1);
    assert!(session.conversation_summary.is_some());
}

#[cfg(unix)]
#[tokio::test]
async fn summary_rejection_with_a_changed_shell_snapshot_does_not_suppress_retry() {
    use super::super::super::maybe_apply_mid_turn_context_compression;
    use bamboo_agent_core::tools::{Tool, ToolCtx, ToolOutcome};
    use bamboo_tools::tools::{ExecCommandTool, WriteStdinTool};
    use std::time::Duration;

    let summary = Arc::new(GatedBackgroundSummary {
        output: COMPLETED_SUMMARY.into(),
        ..Default::default()
    });
    let config = message_summary_config(summary.clone());
    let llm: Arc<dyn LLMProvider> = Arc::new(OversizedSummaryProjection {
        context_to_reject: Some("Shell session handles".into()),
    });
    let mut session = automatic_message_summary_session();
    session.id = "late-summary-shell-snapshot".into();
    let id = session.id.clone();
    let before = archive_state(&session);
    let (events, mut received) = mpsc::channel(32);
    let poll = WriteStdinTool::new();
    let schemas = [poll.to_schema()];
    let tool_context = || {
        let mut context = ToolCtx::none("late-summary-shell-snapshot");
        context.session_id = Some(Arc::from(id.as_str()));
        context
    };
    let (handle, rejected) = {
        let first = maybe_apply_mid_turn_context_compression(
            &mut session,
            &config,
            &llm,
            &events,
            &id,
            "test-model",
            &schemas,
        );
        tokio::pin!(first);
        tokio::select! {
            result = &mut first => panic!("summary did not reach the model: {result:?}"),
            started = tokio::time::timeout(Duration::from_secs(5), summary.started.notified()) => {
                started.expect("summary provider did not start");
            }
        }
        let ToolOutcome::Completed(shell) = ExecCommandTool::new()
            .invoke(
                serde_json::json!({"cmd": "cat", "interactive": true, "yield_time_ms": 250}),
                tool_context(),
            )
            .await
            .unwrap()
        else {
            panic!("expected a live shell");
        };
        let shell: serde_json::Value = serde_json::from_str(&shell.result).unwrap();
        assert_eq!(shell["status"], "running");
        let handle = shell["session_id"].as_str().unwrap().to_owned();
        summary.release.add_permits(8);
        (handle, first.await)
    };
    let ToolOutcome::Completed(terminal) = poll
        .invoke(
            serde_json::json!({"session_id": handle, "eof": true, "yield_time_ms": 5000}),
            tool_context(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a terminal shell result");
    };
    let terminal: serde_json::Value = serde_json::from_str(&terminal.result).unwrap();
    assert_eq!(terminal["exit_code"], 0);
    assert!(!rejected.unwrap());
    assert_eq!(archive_state(&session), before);
    assert!(
        std::iter::from_fn(|| received.try_recv().ok()).any(|event| matches!(
            event,
            AgentEvent::ContextCompressionStatus {status, .. }
                if status.starts_with("failed_postcondition:provider request exceeds target")
        ))
    );
    let initial_requests = summary.requests.lock().unwrap().len();

    let cancel = CancellationToken::new();
    prepare_round_context(
        &mut session,
        &config,
        "test-model",
        &id,
        &schemas,
        &llm,
        Some((&events, &cancel)),
    )
    .await
    .unwrap();
    assert!(summary.requests.lock().unwrap().len() > initial_requests);
    assert_eq!(session.compression_events.len(), 1);
}

#[tokio::test]
async fn equivalent_size_task_edit_allows_a_new_summary_projection() {
    use super::super::super::maybe_apply_mid_turn_context_compression;
    use super::super::{
        build_compression_context_blocks, retrieval_window_preflight, summary_boundary_fixed_tokens,
    };
    use bamboo_domain::{TaskItem, TaskItemStatus, TaskList};

    async fn projection_costs(
        session: &Session,
        config: &AgentLoopConfig,
        llm: &Arc<dyn LLMProvider>,
    ) -> (u32, usize, bool, u32, u32) {
        let budget = config
            .context_management
            .apply_compression_policy(session.token_budget.clone().unwrap());
        let counter = TiktokenTokenCounter::default();
        let preflight =
            retrieval_window_preflight(session, config, "test-model", &[], llm, &budget, &counter)
                .await
                .unwrap();
        let fixed = summary_boundary_fixed_tokens(
            session,
            config,
            "test-model",
            &[],
            llm,
            &budget,
            &counter,
            None,
        )
        .await
        .unwrap();
        let block_tokens = build_compression_context_blocks(session, None)
            .iter()
            .map(|block| counter.count_message(&block.render_runtime_context_message()))
            .sum();
        (
            preflight.active_tokens,
            preflight.ledger_rendered_bytes,
            preflight.history_slice_callable,
            fixed,
            block_tokens,
        )
    }

    let requests = Arc::new(AtomicUsize::new(0));
    let config = message_summary_config(Arc::new(OversizedCompletedSummary {
        requests: requests.clone(),
        oversized: AtomicBool::new(false),
        last_effort: Mutex::new(None),
    }));
    let mut session = automatic_message_summary_session();
    let now = chrono::Utc::now();
    session.task_list = Some(TaskList {
        session_id: session.id.clone(),
        title: String::new(),
        items: vec![TaskItem {
            id: "current-task".into(),
            description: "Document the chosen approach".into(),
            status: TaskItemStatus::InProgress,
            ..TaskItem::default()
        }],
        created_at: now,
        updated_at: now,
    });
    // Event framing can vary the estimated cost of equal-width titles.
    // Use the real preflight and the fixed projection to find an actual tie.
    let probe: Arc<dyn LLMProvider> = Arc::new(OversizedSummaryProjection::default());
    let mut titles = HashMap::new();
    let mut equivalent = None;
    for index in 0..128 {
        let title = format!("Review subject {index:03}");
        session.task_list.as_mut().unwrap().title = title.clone();
        let costs = projection_costs(&session, &config, &probe).await;
        if let Some(original) = titles.insert(costs, title.clone()) {
            equivalent = Some((original, title));
            break;
        }
    }
    let (original, replacement) = equivalent.expect("provider projections with matching estimates");
    let llm: Arc<dyn LLMProvider> = Arc::new(OversizedSummaryProjection {
        context_to_reject: Some(format!("Current Task List: {original}")),
    });
    session.task_list.as_mut().unwrap().title = original;
    let (events, mut received) = mpsc::channel(32);
    assert!(!maybe_apply_mid_turn_context_compression(
        &mut session,
        &config,
        &llm,
        &events,
        "message-summary-1827",
        "test-model",
        &[],
    )
    .await
    .unwrap());
    assert!(
        std::iter::from_fn(|| received.try_recv().ok()).any(|event| matches!(
            event,
            AgentEvent::ContextCompressionStatus {status, .. }
                if status.starts_with("failed_postcondition:provider request exceeds target")
        ))
    );
    let first_requests = requests.load(Ordering::Relaxed);
    assert!(first_requests > 0);
    assert!(session.conversation_summary.is_none());

    let cancel = CancellationToken::new();
    prepare_round_context(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &[],
        &llm,
        Some((&events, &cancel)),
    )
    .await
    .unwrap();
    assert_eq!(requests.load(Ordering::Relaxed), first_requests);

    let original_costs = projection_costs(&session, &config, &llm).await;
    session.task_list.as_mut().unwrap().title = replacement;
    assert_eq!(
        projection_costs(&session, &config, &llm).await,
        original_costs
    );

    prepare_round_context(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &[],
        &llm,
        Some((&events, &cancel)),
    )
    .await
    .unwrap();
    assert!(
        requests.load(Ordering::Relaxed) > first_requests,
        "the same-size Task edit must reopen projection"
    );
    assert_eq!(session.compression_events.len(), 1);
    assert!(session.conversation_summary.is_some());
}

#[tokio::test]
async fn completed_automatic_summary_that_archives_nothing_is_not_immediately_repeated() {
    use super::super::super::maybe_apply_mid_turn_context_compression;

    let requests = Arc::new(AtomicUsize::new(0));
    let provider = Arc::new(OversizedCompletedSummary {
        requests: requests.clone(),
        oversized: std::sync::atomic::AtomicBool::new(true),
        last_effort: Mutex::new(None),
    });
    let reasoning_effort = Arc::new(Mutex::new(ReasoningEffort::Low));
    let configure = || {
        let mut config = message_summary_config(provider.clone());
        let provider = provider.clone();
        let reasoning_effort = reasoning_effort.clone();
        config.auxiliary_model_resolver = Some(Arc::new(move || {
            let model_ref = ProviderModelRef::new("test-provider", "summary-model-763")
                .with_reasoning_effort(*reasoning_effort.lock().unwrap());
            let resolved = ResolvedModel::from_ref(provider.clone(), &model_ref);
            AuxiliaryModelConfig {
                summarization_model_name: Some(resolved.model_name),
                summarization_model_provider: Some(resolved.provider),
                ..Default::default()
            }
        }));
        config
    };
    let config = configure();
    let mut session = automatic_message_summary_session();
    let before = archive_state(&session);
    let llm = noop_llm();
    let (events, mut received) = mpsc::channel(32);
    assert!(!maybe_apply_mid_turn_context_compression(
        &mut session,
        &config,
        &llm,
        &events,
        "message-summary-1827",
        "test-model",
        &[],
    )
    .await
    .unwrap());
    assert!(
        std::iter::from_fn(|| received.try_recv().ok()).any(|event| matches!(
            event,
            AgentEvent::ContextCompressionStatus { phase, status }
                if phase == "mid-turn"
                    && status.starts_with("failed_postcondition:actual summary misses compression target")
        ))
    );
    let first_requests = requests.load(Ordering::Relaxed);
    assert!(first_requests > 0);
    assert_eq!(
        *provider.last_effort.lock().unwrap(),
        Some(ReasoningEffort::Low)
    );
    let cancel = CancellationToken::new();
    prepare_round_context(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &[],
        &llm,
        Some((&events, &cancel)),
    )
    .await
    .unwrap();
    assert_eq!(archive_state(&session), before);
    assert!(session.compression_events.is_empty());
    assert_eq!(
        requests.load(Ordering::Relaxed),
        first_requests,
        "the next preparation repeated a completed summary without a changed candidate",
    );
    assert!(
        std::iter::from_fn(|| received.try_recv().ok()).any(|event| matches!(
            event,
            AgentEvent::ContextCompressionStatus { phase, status }
                if phase == "pre-turn" && status == "deferred_no_progress"
        ))
    );

    // A live Task Summary effort change can alter the result for the same input.
    *reasoning_effort.lock().unwrap() = ReasoningEffort::High;
    prepare_round_context(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &[],
        &llm,
        Some((&events, &cancel)),
    )
    .await
    .unwrap();
    let changed_effort_requests = requests.load(Ordering::Relaxed);
    assert!(
        changed_effort_requests > first_requests,
        "changing Task Summary reasoning effort should permit another attempt",
    );
    assert_eq!(
        *provider.last_effort.lock().unwrap(),
        Some(ReasoningEffort::High)
    );
    assert_eq!(archive_state(&session), before);

    // A new Run with the same provider and history starts with an empty guard.
    let next_run = configure();
    let next_run_cancel = CancellationToken::new();
    prepare_round_context(
        &mut session,
        &next_run,
        "test-model",
        "message-summary-1827",
        &[],
        &llm,
        Some((&events, &next_run_cancel)),
    )
    .await
    .unwrap();
    let fresh_run_requests = requests.load(Ordering::Relaxed);
    assert!(fresh_run_requests > changed_effort_requests);
    assert_eq!(archive_state(&session), before);

    // Editing the source in place supplies new candidate content even though
    // it retains the same message IDs. It can now complete in the first Run.
    session.messages[1]
        .content
        .push_str(" A revised constraint.");
    provider.oversized.store(false, Ordering::Relaxed);
    prepare_round_context(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &[],
        &llm,
        Some((&events, &cancel)),
    )
    .await
    .unwrap();
    assert!(requests.load(Ordering::Relaxed) > fresh_run_requests);
    assert_eq!(session.compression_events.len(), 1);
    assert!(session.messages.iter().any(|message| message.compressed));
}

struct PendingSummaryProvider {
    started: Arc<tokio::sync::Notify>,
    dropped: Arc<tokio::sync::Notify>,
    failure: Option<Arc<tokio::sync::Notify>>,
}

#[async_trait::async_trait]
impl LLMProvider for PendingSummaryProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        struct DropNotice(Arc<tokio::sync::Notify>);
        impl Drop for DropNotice {
            fn drop(&mut self) {
                self.0.notify_one();
            }
        }
        let _drop = DropNotice(self.dropped.clone());
        self.started.notify_one();
        if let Some(failure) = &self.failure {
            failure.notified().await;
            return Err(LLMError::Stream("test summary stream failed".to_owned()));
        }
        std::future::pending().await
    }
}

#[tokio::test]
async fn stopping_a_round_cancels_pending_automatic_message_summary() {
    use crate::runtime::context_compaction::ContextCompactions;
    use crate::runtime::runner::round_lifecycle::execute_llm_round;
    use std::time::Duration;

    use tracing::instrument::WithSubscriber;
    let (logs, subscriber) = recovery::interruption_log();
    let started = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(tokio::sync::Notify::new());
    let provider = Arc::new(PendingSummaryProvider {
        started: started.clone(),
        dropped: dropped.clone(),
        failure: None,
    });
    let mut config = message_summary_config(provider);
    let compactions = ContextCompactions::default();
    config.context_compactions = Some(compactions.clone());
    let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
    config.persistence = Some(persistence);
    let mut session = automatic_message_summary_session();
    let before = archive_state(&session);
    let cancel = CancellationToken::new();
    let (events, mut received) = mpsc::channel(32);
    let (llm, main_requests) = prompt_capture_llm();
    {
        let round = execute_llm_round(
            &mut session,
            &config,
            &llm,
            &events,
            &cancel,
            "message-summary-1827",
            "test-model",
            &[],
            None,
            None,
            None,
        )
        .with_subscriber(subscriber);
        tokio::pin!(round);
        tokio::select! {
            result = &mut round => panic!("round finished before the summary started: {:?}", result.err()),
            result = tokio::time::timeout(Duration::from_secs(5), started.notified()) => {
                result.expect("automatic summary provider should start");
            }
        }
        assert!(compactions.current("message-summary-1827").is_some());
        for _ in 0..events.capacity() {
            events
                .try_send(AgentEvent::ContextCompressionStatus {
                    phase: "pre-turn".into(),
                    status: "test-progress".into(),
                })
                .expect("ordinary progress fills the available event slots");
        }
        assert_eq!(events.capacity(), 0);
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(2), &mut round)
            .await
            .expect("the cancelled round still awaited its automatic summary");
        assert!(matches!(result, Err(AgentError::Cancelled)));
        tokio::time::timeout(Duration::from_secs(1), dropped.notified())
            .await
            .expect("provider request was dropped at the stop boundary");
    }
    let logs = std::fs::read_to_string(logs.path()).unwrap();
    let terminal = logs
        .lines()
        .find(|line| line.contains("Context summary interrupted"))
        .unwrap();
    for field in ["logical_pass_id=", "stage=map", "elapsed_ms=", "cancelled"] {
        assert!(terminal.contains(field), "{terminal}");
    }
    assert!(!terminal.contains(&session.id));
    assert_eq!(archive_state(&session), before);
    assert!(session.compression_events.is_empty());
    assert!(checkpoints.lock().unwrap().is_empty());
    assert!(main_requests.lock().unwrap().is_empty());
    assert!(compactions.current("message-summary-1827").is_none());
    let mut finished = false;
    while let Ok(event) = received.try_recv() {
        match event {
            AgentEvent::ContextCompressionStatus { phase, status }
                if phase == "pre-turn" && status == "cancelled" =>
            {
                assert!(!finished, "one terminal compression status");
                finished = true;
            }
            AgentEvent::ContextSummarized { .. } => {
                panic!("cancelled summary published a success receipt");
            }
            _ => {}
        }
    }
    assert!(
        finished,
        "cancelled summary must settle its progress status"
    );
}

#[tokio::test]
async fn automatic_message_summary_deadline_releases_the_round_without_archiving() {
    use crate::runtime::context_compaction::ContextCompactions;
    use crate::runtime::runner::round_lifecycle::execute_llm_round;
    use futures::FutureExt;
    use std::time::Duration;

    let started = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(tokio::sync::Notify::new());
    let provider = Arc::new(PendingSummaryProvider {
        started: started.clone(),
        dropped: dropped.clone(),
        failure: None,
    });
    let mut config = message_summary_config(provider);
    let compactions = ContextCompactions::default();
    config.context_compactions = Some(compactions.clone());
    let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
    config.persistence = Some(persistence);
    let model = config.model_name.as_deref().unwrap();
    let mut session = automatic_message_summary_session();
    let before = archive_state(&session);
    let cancel = CancellationToken::new();
    let (events, mut received) = mpsc::channel(32);
    let (llm, main_requests) = prompt_capture_llm();
    {
        let before_deadline = tokio::time::Instant::now() + Duration::from_secs(299);
        let round = execute_llm_round(
            &mut session,
            &config,
            &llm,
            &events,
            &cancel,
            "message-summary-1827",
            model,
            &[],
            None,
            None,
            None,
        );
        tokio::pin!(round);
        tokio::select! {
            result = &mut round => panic!("round finished before the summary started: {:?}", result.err()),
            result = tokio::time::timeout(Duration::from_secs(5), started.notified()) => {
                result.expect("automatic summary provider should start");
            }
        }
        assert!(compactions.current("message-summary-1827").is_some());
        // The round sets its summary deadline between polling the round and
        // entering the provider. Keep that startup on wall time.
        let after_deadline = tokio::time::Instant::now() + Duration::from_secs(301);
        tokio::time::pause();
        assert!(
            tokio::time::timeout_at(before_deadline, &mut round)
                .await
                .is_err(),
            "the summary remains eligible before the five-minute deadline",
        );
        tokio::time::timeout_at(after_deadline, &mut round)
            .await
            .unwrap_or_else(|_| {
                let status = std::iter::from_fn(|| received.try_recv().ok())
                    .filter_map(|event| match event {
                        AgentEvent::ContextCompressionStatus { phase, status } => {
                            Some((phase, status))
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                let provider_dropped = dropped.notified().now_or_never().is_some();
                panic!(
                    "automatic compaction still held the round beyond five minutes; status={status:?}, provider_dropped={provider_dropped}, main_requests={}",
                    main_requests.lock().unwrap().len(),
                );
            })
            .expect("a round with sufficient remaining context can continue");
        tokio::time::timeout(Duration::from_secs(1), dropped.notified())
            .await
            .expect("a deferred summary must drop the provider request");
    }

    assert_eq!(archive_state(&session), before);
    let checkpoints = checkpoints.lock().unwrap();
    assert!(
        !checkpoints.is_empty(),
        "the ordinary request checkpoints its ledger"
    );
    assert!(checkpoints
        .iter()
        .all(|state| { state.compression_events.is_empty() && archive_state(state) == before }));
    assert_eq!(main_requests.lock().unwrap().len(), 1);
    assert!(compactions.current("message-summary-1827").is_none());
    let last = serde_json::to_value(compactions.last(&session)).unwrap();
    let recovery = &last["recovery"];
    assert_eq!(recovery["reason"], "deadline", "{last}");
    assert_eq!(recovery["stage"], "map");
    assert_eq!(recovery["phase"], "pre-turn");
    assert!(recovery["elapsed_ms"]
        .as_u64()
        .is_some_and(|v| v >= 299_000));
    assert_eq!(recovery["dispatch"], "continuing");
    assert_eq!(recovery["can_compress_less"], false);
    assert!(recovery["projected_tokens"].is_null());
    let mut deferred = 0;
    while let Ok(event) = received.try_recv() {
        match event {
            AgentEvent::ContextCompressionStatus { phase, status }
                if phase == "pre-turn" && status == "failed_summary_deadline" =>
            {
                deferred += 1;
            }
            AgentEvent::ContextSummarized { .. } => {
                panic!("deferred summary published a success receipt");
            }
            _ => {}
        }
    }
    assert_eq!(deferred, 1);
}

#[tokio::test]
async fn mid_turn_summary_deadline_settles_with_progress_backpressure() {
    use super::super::super::maybe_apply_mid_turn_context_compression;
    use std::time::Duration;

    let started = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(tokio::sync::Notify::new());
    let mut config = message_summary_config(Arc::new(PendingSummaryProvider {
        started: started.clone(),
        dropped: dropped.clone(),
        failure: None,
    }));
    let registry = crate::runtime::context_compaction::ContextCompactions::default();
    config.context_compactions = Some(registry.clone());
    let model = config.model_name.as_deref().unwrap();
    let mut session = automatic_message_summary_session();
    let before = archive_state(&session);
    let llm = noop_llm();
    let (events, mut received) = mpsc::channel(8);
    {
        let compaction = maybe_apply_mid_turn_context_compression(
            &mut session,
            &config,
            &llm,
            &events,
            "message-summary-1827",
            model,
            &[],
        );
        tokio::pin!(compaction);
        tokio::select! {
            result = &mut compaction => panic!("compaction finished before provider start: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(5), started.notified()) => {
                result.expect("automatic summary provider should start");
            }
        }
        // Keep startup on wall time and freeze the clock with the provider pending.
        tokio::time::pause();
        while events
            .try_send(AgentEvent::ContextCompressionStatus {
                phase: "mid-turn".into(),
                status: "test-progress".into(),
            })
            .is_ok()
        {}
        let applied = tokio::time::timeout(Duration::from_secs(301), &mut compaction)
            .await
            .expect("a full progress channel must not block the summary deadline")
            .unwrap();
        assert!(!applied);
        tokio::time::timeout(Duration::from_secs(1), dropped.notified())
            .await
            .expect("the pending summary request should be dropped");
    }
    tokio::time::resume();
    let status = serde_json::to_value(registry.last(&session)).unwrap();
    assert_eq!(status["recovery"]["dispatch"], "unconfirmed");
    assert_eq!(
        std::iter::from_fn(|| received.try_recv().ok())
            .filter(|event| matches!(
                event,
                AgentEvent::ContextCompressionStatus { phase, status }
                    if phase == "mid-turn" && status == "failed_summary_deadline"
            ))
            .count(),
        1,
    );

    let cancel = CancellationToken::new();
    tokio::time::timeout(
        Duration::from_secs(1),
        prepare_round_context(
            &mut session,
            &config,
            model,
            "message-summary-1827",
            &[],
            &llm,
            Some((&events, &cancel)),
        ),
    )
    .await
    .expect("the unchanged history should not start a second summary pass")
    .unwrap();
    assert_eq!(archive_state(&session), before);
    assert!(session.compression_events.is_empty());
    assert!(
        !std::iter::from_fn(|| received.try_recv().ok()).any(|event| matches!(
            event,
            AgentEvent::ContextCompressionStatus { status, .. } if status == "deferred_no_progress"
        ))
    );
}

#[tokio::test(start_paused = true)]
async fn automatic_summary_setup_outcomes_do_not_wait_for_progress_slots() {
    use super::super::super::maybe_apply_mid_turn_context_compression;
    use std::time::Duration;

    for model_error in [Some("test summary provider is unavailable"), None] {
        let llm = noop_llm();
        let mut config = message_summary_config(llm.clone());
        config.auxiliary_model_resolver = Some(Arc::new(move || AuxiliaryModelConfig {
            summarization_model_error: model_error.map(str::to_owned),
            ..Default::default()
        }));
        let mut session = automatic_message_summary_session();
        let before = archive_state(&session);
        let (events, _received) = mpsc::channel(2);
        for _ in 0..events.capacity() {
            events
                .try_send(AgentEvent::ContextCompressionStatus {
                    phase: "mid-turn".into(),
                    status: "test-progress".into(),
                })
                .unwrap();
        }
        let outcome = tokio::time::timeout(
            Duration::from_secs(1),
            maybe_apply_mid_turn_context_compression(
                &mut session,
                &config,
                &llm,
                &events,
                "message-summary-1827",
                config.model_name.as_deref().unwrap(),
                &[],
            ),
        )
        .await
        .expect("model setup must finish when the progress queue is full");
        if let Some(message) = model_error {
            assert!(matches!(outcome, Err(AgentError::Budget(error)) if error.contains(message)));
        } else {
            assert!(!outcome.unwrap());
        }
        assert_eq!(archive_state(&session), before);
    }
}

#[tokio::test]
async fn failed_automatic_summary_reports_through_a_full_progress_queue() {
    use super::super::super::maybe_apply_mid_turn_context_compression;
    use std::time::Duration;

    let started = Arc::new(tokio::sync::Notify::new());
    let failure = Arc::new(tokio::sync::Notify::new());
    let config = message_summary_config(Arc::new(PendingSummaryProvider {
        started: started.clone(),
        dropped: Arc::new(tokio::sync::Notify::new()),
        failure: Some(failure.clone()),
    }));
    let mut session = automatic_message_summary_session();
    let llm = noop_llm();
    let (events, mut received) = mpsc::channel(8);
    let compaction = maybe_apply_mid_turn_context_compression(
        &mut session,
        &config,
        &llm,
        &events,
        "message-summary-1827",
        config.model_name.as_deref().unwrap(),
        &[],
    );
    tokio::pin!(compaction);
    tokio::select! {
        result = &mut compaction => panic!("compaction finished before provider start: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(5), started.notified()) => {
            result.expect("automatic summary provider should start");
        }
    }
    tokio::time::pause();
    for _ in 0..events.capacity() {
        events
            .try_send(AgentEvent::ContextCompressionStatus {
                phase: "mid-turn".into(),
                status: "test-progress".into(),
            })
            .unwrap();
    }
    failure.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(1), &mut compaction)
        .await
        .expect("reporting a provider failure must not wait for a progress slot");
    assert!(matches!(result, Err(AgentError::Budget(_))));
    assert!(
        std::iter::from_fn(|| received.try_recv().ok()).any(|event| matches!(
            event,
            AgentEvent::ContextCompressionStatus { phase, status }
                if phase == "mid-turn" && status.starts_with("failed:")
        ))
    );
}

#[tokio::test]
async fn archive_projection_timeout_is_shared_by_the_round_reprepare() {
    use crate::runtime::runner::round_lifecycle::execute_llm_round;
    use std::time::Duration;

    struct StalledArchiveProjection {
        entered: Arc<tokio::sync::Notify>,
        staged_projections: Arc<AtomicUsize>,
        capture: PromptCaptureLlmProvider,
    }

    #[async_trait::async_trait]
    impl LLMProvider for StalledArchiveProjection {
        async fn chat_stream(
            &self,
            messages: &[Message],
            tools: &[ToolSchema],
            max_output_tokens: Option<u32>,
            model: &str,
        ) -> bamboo_llm::provider::Result<LLMStream> {
            self.capture
                .chat_stream(messages, tools, max_output_tokens, model)
                .await
        }

        async fn provider_visible_tool_footprint(
            &self,
            ir: &PromptIR,
            _tools: &[ToolSchema],
            _model: &str,
            _required_tool: Option<&str>,
        ) -> bamboo_llm::provider::Result<ProviderVisibleToolFootprint> {
            let contains_summary =
                |text: &str| text.contains("A compact statement of the retained decisions.");
            if contains_summary(&ir.system_text)
                || ir
                    .segments
                    .iter()
                    .flat_map(|segment| &segment.messages)
                    .any(|message| contains_summary(&message.content))
            {
                self.staged_projections.fetch_add(1, Ordering::Relaxed);
                self.entered.notify_one();
                return std::future::pending().await;
            }
            Ok(ProviderVisibleToolFootprint::default())
        }
    }

    let entered = Arc::new(tokio::sync::Notify::new());
    let staged_projections = Arc::new(AtomicUsize::new(0));
    let main_requests = Arc::new(Mutex::new(Vec::new()));
    let llm: Arc<dyn LLMProvider> = Arc::new(StalledArchiveProjection {
        entered: entered.clone(),
        staged_projections: staged_projections.clone(),
        capture: PromptCaptureLlmProvider {
            requests: main_requests.clone(),
        },
    });
    let mut config = message_summary_config(Arc::new(OversizedCompletedSummary {
        requests: Arc::new(AtomicUsize::new(0)),
        oversized: std::sync::atomic::AtomicBool::new(false),
        last_effort: Mutex::new(None),
    }));
    let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
    config.persistence = Some(persistence);
    let mut session = automatic_message_summary_session();
    let before = archive_state(&session);
    let cancel = CancellationToken::new();
    let (events, mut received) = mpsc::channel(32);
    {
        let round = execute_llm_round(
            &mut session,
            &config,
            &llm,
            &events,
            &cancel,
            "message-summary-1827",
            config.model_name.as_deref().unwrap(),
            &[],
            None,
            None,
            None,
        );
        tokio::pin!(round);
        tokio::select! {
            result = &mut round => panic!("round finished before the staged projection: {:?}", result.err()),
            result = tokio::time::timeout(Duration::from_secs(5), entered.notified()) => {
                result.expect("staged summary should reach the projection");
            }
        }
        tokio::time::pause();
        tokio::time::timeout(Duration::from_secs(301), &mut round)
            .await
            .expect("a bookkeeping reprepare must not restart the deadline")
            .expect("the original request should fit without an archive");
    }
    assert_eq!(staged_projections.load(Ordering::Relaxed), 1);
    assert_eq!(main_requests.lock().unwrap().len(), 1);
    assert_eq!(archive_state(&session), before);
    assert!(session.compression_events.is_empty());
    let checkpoints = checkpoints.lock().unwrap();
    assert!(!checkpoints.is_empty());
    assert!(checkpoints
        .iter()
        .all(|checkpoint| checkpoint.compression_events.is_empty()));
    assert_eq!(
        std::iter::from_fn(|| received.try_recv().ok())
            .filter(|event| matches!(
                event,
                AgentEvent::ContextCompressionStatus { status, .. } if status == "failed_summary_deadline"
            ))
            .count(),
        1,
    );
}

#[tokio::test]
async fn summary_archive_checkpoint_can_finish_after_the_provider_deadline() {
    use super::super::super::maybe_apply_mid_turn_context_compression;
    use std::time::Duration;

    struct SlowArchiveCheckpoint {
        entered: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl RuntimeSessionPersistence for SlowArchiveCheckpoint {
        async fn save_runtime_session(&self, _session: &mut Session) -> io::Result<()> {
            Ok(())
        }

        async fn checkpoint_retrieval_window(
            &self,
            _expected: &Session,
            staged: &mut Session,
        ) -> io::Result<RetrievalWindowCheckpointOutcome> {
            assert_eq!(staged.compression_events.len(), 1);
            self.entered.notify_one();
            tokio::time::sleep(Duration::from_secs(301)).await;
            Ok(RetrievalWindowCheckpointOutcome::Committed)
        }
    }

    let entered = Arc::new(tokio::sync::Notify::new());
    let (summary_provider, summary_requests) = prompt_capture_llm();
    let mut config = message_summary_config(summary_provider);
    config.persistence = Some(Arc::new(SlowArchiveCheckpoint {
        entered: entered.clone(),
    }));
    let mut session = automatic_message_summary_session();
    let llm = noop_llm();
    let (events, mut received) = mpsc::channel(32);
    {
        let compaction = maybe_apply_mid_turn_context_compression(
            &mut session,
            &config,
            &llm,
            &events,
            "message-summary-1827",
            config.model_name.as_deref().unwrap(),
            &[],
        );
        tokio::pin!(compaction);
        tokio::select! {
            result = &mut compaction => panic!("compaction finished before checkpoint entry: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(5), entered.notified()) => {
                result.expect("a timely summary should enter the archive checkpoint");
            }
        }
        tokio::time::pause();
        let applied = tokio::time::timeout(Duration::from_secs(302), &mut compaction)
            .await
            .expect("the admitted checkpoint should complete")
            .unwrap();
        assert!(applied);
    }
    assert!(!summary_requests.lock().unwrap().is_empty());
    assert_eq!(session.compression_events.len(), 1);
    assert!(std::iter::from_fn(|| received.try_recv().ok())
        .any(|event| matches!(event, AgentEvent::ContextSummarized { .. })));
}

async fn run_message_summary(
    session: &mut Session,
    config: &AgentLoopConfig,
) -> Result<bool, AgentError> {
    run_message_summary_with_events(session, config, None).await
}

async fn run_message_summary_with_events(
    session: &mut Session,
    config: &AgentLoopConfig,
    events: Option<&tokio::sync::mpsc::Sender<AgentEvent>>,
) -> Result<bool, AgentError> {
    let budget = session.token_budget.clone().unwrap();
    maybe_apply_summary_context_compression_with_budget(
        session,
        config,
        "test-model",
        "message-summary-1827",
        &[],
        &noop_llm(),
        &budget,
        events,
        "pre-turn",
        None,
        None,
        None,
        &Default::default(),
    )
    .await
}

#[tokio::test]
async fn message_summary_excludes_tools_and_metadata_from_summary_and_next_request() {
    let mut session = message_summary_session();
    session.force_manual_compression = Some("PRIVATE_MANUAL_TOOL_ARGUMENT".into());
    session.messages.insert(
        session.messages.len() - 1,
        Message::tool_result("older-call", "PRIVATE_TOOL_ORPHAN"),
    );
    let originals = session.messages.clone();
    let current = session.messages.last().unwrap().clone();
    let boundary = provider_transcript_boundary_sha256(Some("test"), Some("openai")).unwrap();
    session
        .activate_provider_transcript_route(
            ProviderFamily::OpenAi,
            ProviderProtocol::OpenAiResponsesV1,
            &boundary,
        )
        .unwrap();
    let item = ProviderTranscriptItem::try_from_payload(
        ProviderFamily::OpenAi, ProviderProtocol::OpenAiResponsesV1,
        ProviderTranscriptOrigin::Provider, ProviderTranscriptAuthor::Model,
        serde_json::json!({"type":"reasoning","id":"native-private","summary":[{"type":"summary_text","text":"PRIVATE_NATIVE_REASONING"}]}),
    ).unwrap();
    let search = ProviderTranscriptItem::try_from_payload(
        ProviderFamily::OpenAi,
        ProviderProtocol::OpenAiResponsesV1,
        ProviderTranscriptOrigin::Provider,
        ProviderTranscriptAuthor::Model,
        serde_json::json!({
            "type": "tool_search_call",
            "id": "native-private-search",
            "execution": "client",
            "call_id": "native-private-search-call",
            "status": "completed",
            "arguments": {"query": "PRIVATE_NATIVE_SEARCH"}
        }),
    )
    .unwrap();
    session
        .append_provider_transcript_group(&originals[2].id, None, vec![item, search])
        .unwrap();
    let (provider, requests) = prompt_capture_llm();
    let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
    let mut config = message_summary_config(provider);
    config.persistence = Some(persistence);
    assert!(run_message_summary(&mut session, &config).await.unwrap());

    let captured = requests.lock().unwrap().clone();
    let sent = serde_json::to_string(&captured).unwrap();
    for prose in [
        "OLDER_USER_PROSE",
        "ASSISTANT_WITH_CALL_PROSE",
        "RECENT_ASSISTANT_PROSE",
    ] {
        assert!(sent.contains(prose), "missing eligible prose: {prose}");
    }
    for excluded in [
        "PRIVATE_TOOL_NAME",
        "PRIVATE_TOOL_ARGUMENT",
        "PRIVATE_TOOL_RESULT",
        "PRIVATE_REASONING",
        "PRIVATE_SIGNATURE",
        "PRIVATE_METADATA",
        "PRIVATE_NATIVE_REASONING",
        "PRIVATE_MANUAL_TOOL_ARGUMENT",
        "PRIVATE_TOOL_ORPHAN",
    ] {
        assert!(!sent.contains(excluded), "summary source leaked {excluded}");
    }
    assert!(captured
        .iter()
        .flatten()
        .all(|message| message.tool_calls.is_none() && message.tool_call_id.is_none()));
    assert!(!session
        .metadata
        .contains_key("responses.previous_response_id"));
    assert_eq!(
        session.provider_transcript.last_reset_reason(),
        Some(ProviderTranscriptResetReason::Compression)
    );
    assert!(session
        .provider_transcript
        .replayable_groups(
            ProviderFamily::OpenAi,
            ProviderProtocol::OpenAiResponsesV1,
            &boundary
        )
        .is_empty());
    assert_eq!(
        session.compression_events.last().unwrap().kind,
        bamboo_domain::CompressionEventKind::MessageSummary
    );
    assert!(session.force_manual_compression.is_none());
    assert_eq!(checkpoints.lock().unwrap().len(), 1);
    for original in originals {
        let stored = session
            .messages
            .iter()
            .find(|message| message.id == original.id)
            .unwrap();
        assert_eq!(stored.content, original.content);
        assert_eq!(stored.tool_calls, original.tool_calls);
        assert_eq!(stored.reasoning, original.reasoning);
    }
    assert!(session
        .messages
        .iter()
        .any(|message| message.id == current.id
            && !message.compressed
            && message.content == current.content));
    let prepared = prepare_round_context(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &[],
        &noop_llm(),
        None,
    )
    .await
    .unwrap();
    assert!(prepared
        .prepared_context
        .messages
        .iter()
        .all(|message| message.role != Role::Tool
            && message.tool_calls.is_none()
            && message.tool_call_id.is_none()));
    assert!(!serde_json::to_string(&prepared.prepared_context.messages)
        .unwrap()
        .contains("PRIVATE_TOOL"));
}

#[tokio::test]
async fn message_summary_waits_for_every_result_in_the_active_batch() {
    let mut session = message_summary_session();
    let mut calls = session.messages[2].tool_calls.clone().unwrap();
    calls[0].id = "first-call".into();
    calls.push(ToolCall {
        id: "second-call".into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "Read".into(),
            arguments: "{}".into(),
        },
    });
    session.add_message(Message::assistant("", Some(calls)));
    session.add_message(Message::tool_result("first-call", "FIRST_PRIVATE_RESULT"));
    let before = archive_state(&session);
    let (provider, requests) = prompt_capture_llm();
    let config = message_summary_config(provider);
    let (tx, mut rx) = mpsc::channel(8);
    assert!(!maybe_apply_host_context_compression(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &[],
        &noop_llm(),
        Some(&tx),
        "pre-turn",
    )
    .await
    .unwrap());
    assert!(matches!(
        rx.try_recv(),
        Ok(AgentEvent::ContextCompressionStatus { status, .. }) if status == "deferred_tool_protocol"
    ));
    assert_eq!(archive_state(&session), before);
    assert!(requests.lock().unwrap().is_empty());
    assert!(session.force_manual_compression.is_some());
    session.add_message(Message::tool_result("second-call", "SECOND_PRIVATE_RESULT"));
    assert!(run_message_summary(&mut session, &config).await.unwrap());
    assert!(session
        .messages
        .iter()
        .filter(|message| !message.compressed)
        .all(|message| message.role != Role::Tool && message.tool_calls.is_none()));
}

#[tokio::test]
async fn automatic_message_summary_compresses_once_after_the_last_tool_result() {
    use super::super::super::maybe_apply_mid_turn_context_compression;
    use bamboo_agent_core::Storage;

    let mut session = message_summary_session();
    session.force_manual_compression = None;
    let mut calls = session.messages[2].tool_calls.clone().unwrap();
    let abandoned_poll = Message::assistant(
        "",
        Some(vec![ToolCall {
            id: "abandoned-poll".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "write_stdin".into(),
                arguments: r#"{"session_id":"previous-shell","chars":""}"#.into(),
            },
        }]),
    );
    let previous_turn_end = session.messages.len() - 1;
    session
        .messages
        .insert(previous_turn_end, abandoned_poll.clone());
    let late_result =
        Message::tool_result("private-tool-call", "Late output from the earlier batch");
    session
        .messages
        .insert(previous_turn_end + 1, late_result.clone());
    let mut second = calls[0].clone();
    second.id = "last-call".into();
    calls.push(second);
    session.add_message(Message::assistant("", Some(calls)));
    session.add_message(Message::tool_result(
        "private-tool-call",
        "tool output ".repeat(14_500),
    ));
    let before = archive_state(&session);
    let budget = session.token_budget.as_ref().unwrap();
    assert!(
        TiktokenTokenCounter::default().count_messages(&session.messages)
            > budget.compression_trigger_context_tokens()
    );
    let (provider, requests) = prompt_capture_llm();
    let mut config = message_summary_config(provider);
    let directory = tempfile::tempdir().unwrap();
    let storage = Arc::new(
        bamboo_storage::SessionStoreV2::new(directory.path().to_path_buf())
            .await
            .unwrap(),
    );
    storage.save_session(&session).await.unwrap();
    config.persistence = Some(Arc::new(bamboo_storage::LockedSessionStore::new(
        storage.clone(),
    )));
    let llm = noop_llm();
    let (tx, mut rx) = mpsc::channel(32);

    assert!(!maybe_apply_mid_turn_context_compression(
        &mut session,
        &config,
        &llm,
        &tx,
        "message-summary-1827",
        "test-model",
        &[],
    )
    .await
    .unwrap());
    assert_eq!(archive_state(&session), before);
    assert!(requests.lock().unwrap().is_empty());
    assert!(
        rx.try_recv().is_err(),
        "no compaction attempt for a partial batch"
    );

    session.add_message(Message::tool_result("last-call", "LAST_PRIVATE_RESULT"));
    assert!(maybe_apply_mid_turn_context_compression(
        &mut session,
        &config,
        &llm,
        &tx,
        "message-summary-1827",
        "test-model",
        &[],
    )
    .await
    .unwrap());
    let summary_requests = requests.lock().unwrap().len();
    assert!(summary_requests > 0);
    assert!(!maybe_apply_host_context_compression(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &[],
        &llm,
        Some(&tx),
        "pre-turn",
    )
    .await
    .unwrap());
    assert_eq!(requests.lock().unwrap().len(), summary_requests);
    assert_eq!(session.compression_events.len(), 1);
    let applied = &session.compression_events[0];
    assert!(applied.usage_after_percent <= config.context_management.target_usage_ratio * 100.0);
    assert!(session
        .messages
        .iter()
        .filter(|message| !message.compressed)
        .all(|message| message.role != Role::Tool && message.tool_calls.is_none()));
    let statuses = std::iter::from_fn(|| rx.try_recv().ok())
        .filter_map(|event| match event {
            AgentEvent::ContextCompressionStatus { status, .. }
                if matches!(
                    status.as_str(),
                    "started" | "completed" | "deferred_tool_protocol"
                ) =>
            {
                Some(status)
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(statuses, ["started", "completed"]);

    let reopened = bamboo_storage::SessionStoreV2::new(directory.path().to_path_buf())
        .await
        .unwrap();
    let saved = reopened.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(saved.compression_events.len(), 1);
    assert_eq!(saved.compression_events[0].id, applied.id);
    assert_eq!(saved.messages.len(), session.messages.len());
    for (saved, original) in saved.messages[previous_turn_end..]
        .iter()
        .zip([abandoned_poll, late_result])
    {
        let mut saved = saved.clone();
        assert!(saved.compressed);
        assert_eq!(
            saved.compressed_by_event_id.take().as_ref(),
            Some(&applied.id)
        );
        saved.compressed = false;
        assert_eq!(
            serde_json::to_value(saved).unwrap(),
            serde_json::to_value(original).unwrap()
        );
    }
}

#[tokio::test]
async fn message_summary_rebuilds_a_mixed_legacy_summary_from_saved_prose() {
    let mut session = message_summary_session();
    session.messages[1].compressed = true;
    session.conversation_summary = Some(bamboo_domain::ConversationSummary::new(
        "PRIVATE_LEGACY_TOOL_SUMMARY",
        1,
        10,
    ));
    let mut recovery = Message::assistant(
        "[post-compaction-recovery]\nPRIVATE_RECOVERY_TOOL_PATH",
        None,
    );
    recovery.never_compress = true;
    session.messages.insert(2, recovery);
    let (provider, requests) = prompt_capture_llm();
    assert!(
        run_message_summary(&mut session, &message_summary_config(provider))
            .await
            .unwrap()
    );
    let sent = serde_json::to_string(&*requests.lock().unwrap()).unwrap();
    assert!(sent.contains("OLDER_USER_PROSE"));
    assert!(!sent.contains("PRIVATE_LEGACY_TOOL_SUMMARY"));
    assert!(!sent.contains("PRIVATE_RECOVERY_TOOL_PATH"));
    assert!(session
        .messages
        .iter()
        .filter(|message| !message.compressed)
        .all(|message| !message.content.contains("PRIVATE_RECOVERY_TOOL_PATH")));
}

#[tokio::test]
async fn message_summary_drops_tool_only_history_without_calling_a_model() {
    let mut session = message_summary_session();
    session.messages.retain(|message| {
        message.role == Role::System
            || message.tool_calls.is_some()
            || message.role == Role::Tool
            || message.content.starts_with("CURRENT_USER_REQUEST")
    });
    session
        .messages
        .iter_mut()
        .find(|message| message.tool_calls.is_some())
        .unwrap()
        .content
        .clear();
    let (provider, requests) = prompt_capture_llm();
    let mut config = message_summary_config(provider);
    config.summarization_model_name = None;
    assert!(run_message_summary(&mut session, &config).await.unwrap());
    assert!(requests.lock().unwrap().is_empty());
    assert!(session.conversation_summary.is_none());
    assert!(session
        .messages
        .iter()
        .filter(|message| !message.compressed)
        .all(|message| message.role != Role::Tool && message.tool_calls.is_none()));
}

#[tokio::test]
async fn message_summary_model_failure_preserves_history_and_retry_request() {
    let mut session = message_summary_session();
    let before = archive_state(&session);
    let (provider, _) = bounded_compression_llm(BoundedFailureMode::Call(1));
    assert!(
        run_message_summary(&mut session, &message_summary_config(provider))
            .await
            .is_err()
    );
    assert_eq!(archive_state(&session), before);
    assert!(session.conversation_summary.is_none());
    assert!(session.compression_events.is_empty());
    assert!(session.force_manual_compression.is_some());
    assert!(session
        .metadata
        .contains_key("responses.previous_response_id"));
}

#[tokio::test]
async fn chat_message_summary_gives_reasoning_room_from_the_first_request() {
    for unlimited_output in [true, false] {
        for effort in [None, Some(bamboo_domain::ReasoningEffort::High)] {
            assert_chat_summary_uses_model_output_limit(unlimited_output, effort).await;
        }
    }
}

async fn assert_chat_summary_uses_model_output_limit(
    unlimited_output: bool,
    effort: Option<bamboo_domain::ReasoningEffort>,
) {
    const MODEL_OUTPUT_LIMIT: u64 = 1_000;
    const SUMMARY: &str = "The chosen design is recorded.";
    const REASONING: &str = "Private fixture reasoning";
    let model = "summary-secondary";
    let limit_field = if effort.is_some() {
        "max_completion_tokens"
    } else {
        "max_tokens"
    };
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "data": [{"id": model, "max_input_tokens": 16_000, "max_output_tokens": MODEL_OUTPUT_LIMIT}],
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(move |request: &Request| {
            let body: serde_json::Value = request.body_json().unwrap();
            if body[limit_field].as_u64() == Some(MODEL_OUTPUT_LIMIT) {
                return chat_summary_stream(SUMMARY);
            }
            chat_completion_stream(
                serde_json::json!({"reasoning_content": REASONING}),
                "length",
            )
        })
        .mount(&server)
        .await;

    let directory = tempfile::tempdir().unwrap();
    tokio::fs::write(
        directory.path().join("model_limits.json"),
        serde_json::to_vec(&serde_json::json!([{
            "model_pattern": "",
            "max_context_tokens": 262_144,
            "unlimited_output": unlimited_output,
        }]))
        .unwrap(),
    )
    .await
    .unwrap();
    let provider = bamboo_llm::OpenAIProvider::new("test-key")
        .with_base_url(server.uri())
        .with_client(reqwest::Client::builder().no_proxy().build().unwrap());
    let mut target = bamboo_domain::ProviderModelRef::new("openai", model);
    target.reasoning_effort = effort;
    let resolved = bamboo_llm::ResolvedModel::from_ref(Arc::new(provider), &target);
    let mut config = message_summary_config(resolved.provider);
    config.app_data_dir = Some(directory.path().to_path_buf());
    config.summarization_model_name = Some(resolved.model_name);
    let mut session = message_summary_session();
    assert!(run_message_summary(&mut session, &config).await.unwrap());
    assert_eq!(session.compression_events.len(), 1);
    assert_eq!(session.conversation_summary.unwrap().content, SUMMARY);

    let bodies = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|request| request.url.path() == "/chat/completions")
        .map(|request| request.body_json::<serde_json::Value>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        bodies.len(),
        2,
        "map and final reduce succeed on the first request"
    );
    let expected_effort = effort.map(|value| serde_json::json!(value.as_str()));
    for body in &bodies {
        assert_eq!(body[limit_field], MODEL_OUTPUT_LIMIT);
        assert_eq!(body.get("reasoning_effort"), expected_effort.as_ref());
        assert!(!body.to_string().contains(REASONING));
    }
}

#[tokio::test]
async fn chat_message_summary_leaves_reasoning_room_for_a_near_window_map() {
    const MODEL: &str = "summary-secondary";
    const CONTEXT_TOKENS: u32 = 32_000;
    const OUTPUT_LIMIT: u64 = 64_000;
    const SAFETY_MARGIN: u32 = 1_000;
    const REASONING_TOKENS: u64 = 7_000;
    const SUMMARY: &str = "The chosen design is recorded.";
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "data": [{"id": MODEL, "max_context_tokens": CONTEXT_TOKENS, "max_output_tokens": OUTPUT_LIMIT}],
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(|request: &Request| {
            let body: serde_json::Value = request.body_json().unwrap();
            let output = body["max_tokens"].as_u64().unwrap();
            let messages = body["messages"].as_array().unwrap();
            let prompt = [
                Message::system(messages[0]["content"].as_str().unwrap()),
                Message::user(messages[1]["content"].as_str().unwrap()),
            ];
            let input = TiktokenTokenCounter::default().count_messages(&prompt);
            assert!(
                u64::from(input + SAFETY_MARGIN) + output <= u64::from(CONTEXT_TOKENS * 80 / 100)
            );
            assert!(output <= OUTPUT_LIMIT);

            if prompt[0].content.contains("map stage") && output <= REASONING_TOKENS {
                let finish = r#"{"choices":[{"delta":{},"finish_reason":"length"}]}"#;
                let usage = serde_json::json!({"choices": [], "usage": {
                    "prompt_tokens": input,
                    "completion_tokens": output,
                    "completion_tokens_details": {"reasoning_tokens": output},
                }});
                return ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(format!(
                        "data: {finish}\n\ndata: {usage}\n\ndata: [DONE]\n\n"
                    ));
            }
            chat_summary_stream(SUMMARY)
        })
        .mount(&server)
        .await;

    let directory = tempfile::tempdir().unwrap();
    let provider = bamboo_llm::OpenAIProvider::new("test-key")
        .with_base_url(server.uri())
        .with_client(reqwest::Client::builder().no_proxy().build().unwrap());
    let mut config = message_summary_config(Arc::new(provider));
    config.app_data_dir = Some(directory.path().to_path_buf());
    config.summarization_model_name = Some(MODEL.to_string());
    let mut session = message_summary_session();
    session.messages[1].content = format!(
        "Long source begins.{} Long source ends.",
        " evidence".repeat(19_900)
    );

    assert!(run_message_summary(&mut session, &config).await.unwrap());
    assert_eq!(session.compression_events.len(), 1);
    assert!(session.messages[1].compressed);
    assert_eq!(session.conversation_summary.unwrap().content, SUMMARY);

    let bodies = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|request| request.url.path() == "/chat/completions")
        .map(|request| request.body_json::<serde_json::Value>().unwrap())
        .collect::<Vec<_>>();
    assert!(bodies[0]["max_tokens"].as_u64().unwrap() > REASONING_TOKENS);
}

#[tokio::test]
async fn messages_message_summary_keeps_effort_and_fits_reasoning_plus_visible_summary() {
    for (reported_output, role_effort) in [(None, true), (Some(48_000), false), (Some(8_000), true)]
    {
        assert_messages_summary_capacity(reported_output, role_effort, None).await;
    }
}

#[tokio::test]
async fn messages_message_summary_does_not_archive_a_clipped_summary() {
    for reason in ["max_tokens", "model_context_window_exceeded"] {
        assert_messages_summary_capacity(Some(48_000), true, Some(reason)).await;
    }
}

async fn assert_messages_summary_capacity(
    reported_output: Option<u64>,
    role_effort: bool,
    truncated_stop_reason: Option<&'static str>,
) {
    const MODEL: &str = "dashscope.deepseek-v4.1-flash-1017";
    const REASONING_TOKENS: u64 = 30_000;
    const MESSAGES_ROUTE_OUTPUT_LIMIT: u32 = 64_000;
    let expected_limit = reported_output.unwrap_or(u64::from(MESSAGES_ROUTE_OUTPUT_LIMIT));
    let summary = " evidence".repeat(1_950).trim_start().to_owned();
    let summary_tokens = TiktokenTokenCounter::default().count_text(&summary);
    assert!((1_900..2_000).contains(&summary_tokens));
    let output_needed = REASONING_TOKENS + u64::from(summary_tokens);

    let server = MockServer::start().await;
    let mut model_info = serde_json::json!({"id": MODEL});
    if let Some(max_tokens) = reported_output {
        model_info["max_tokens"] = max_tokens.into();
    }
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "data": [model_info],
        })))
        .expect(1)
        .mount(&server)
        .await;
    let visible_summary = summary.clone();
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(move |request: &Request| {
            let body: serde_json::Value = request.body_json().unwrap();
            let max_tokens = body["max_tokens"].as_u64().unwrap();
            if max_tokens >= output_needed {
                return messages_summary_stream(
                    Some(&visible_summary),
                    output_needed,
                    REASONING_TOKENS,
                    truncated_stop_reason.unwrap_or("end_turn"),
                );
            }
            messages_summary_stream(None, max_tokens, max_tokens, "max_tokens")
        })
        .mount(&server)
        .await;

    let directory = tempfile::tempdir().unwrap();
    let mut provider = bamboo_llm::AnthropicProvider::new("test-key")
        .with_base_url(server.uri())
        .with_client(reqwest::Client::builder().no_proxy().build().unwrap());
    if reported_output.is_none() {
        provider = provider.with_max_tokens(MESSAGES_ROUTE_OUTPUT_LIMIT);
    }
    let mut target = bamboo_domain::ProviderModelRef::new("messages", MODEL);
    if role_effort {
        target = target.with_reasoning_effort(bamboo_domain::ReasoningEffort::Max);
    } else {
        provider = provider.with_reasoning_effort(Some(bamboo_domain::ReasoningEffort::Max));
    }
    let resolved = bamboo_llm::ResolvedModel::from_ref(Arc::new(provider), &target);
    let mut config = message_summary_config(resolved.provider);
    config.app_data_dir = Some(directory.path().to_path_buf());
    config.summarization_model_name = Some(resolved.model_name);

    let mut session = message_summary_session();
    session.messages[1].content = " evidence".repeat(9_700);
    let before = archive_state(&session);
    let result = run_message_summary(&mut session, &config).await;
    let complete = expected_limit >= output_needed && truncated_stop_reason.is_none();
    if complete {
        assert!(result.unwrap());
        assert_eq!(session.compression_events.len(), 1);
        assert_eq!(
            session.compression_events[0].actual_summary_tokens,
            summary_tokens
        );
        assert_eq!(session.conversation_summary.unwrap().content, summary);
    } else {
        assert!(matches!(result, Err(AgentError::EmptyContextSummary)));
        assert_eq!(archive_state(&session), before);
        assert!(session.conversation_summary.is_none());
        assert!(session.compression_events.is_empty());
    }

    let bodies = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| request.url.path() == "/messages")
        .map(|request| request.body_json::<serde_json::Value>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(bodies.len(), if complete { 2 } else { 1 });
    let map_prompt = bodies[0]["messages"][0]["content"][0]["text"]
        .as_str()
        .expect("map prompt");
    let visible_target = map_prompt
        .split_once("Target approximately ")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .and_then(|target| target.parse::<u64>().ok())
        .expect("visible summary length guidance");
    assert!((1_900..2_000).contains(&visible_target));
    for body in bodies {
        assert_eq!(body["model"], MODEL);
        assert_eq!(body["thinking"]["type"], "adaptive");
        assert_eq!(body["output_config"]["effort"], "max");
        assert_eq!(body["max_tokens"], expected_limit);
    }
}

fn messages_summary_stream(
    text: Option<&str>,
    output_tokens: u64,
    thinking_tokens: u64,
    stop_reason: &str,
) -> ResponseTemplate {
    let mut events = Vec::new();
    if let Some(text) = text {
        events.extend([
            (
                "content_block_start",
                serde_json::json!({"index": 0, "content_block": {"type": "text", "text": ""}}),
            ),
            (
                "content_block_delta",
                serde_json::json!({"index": 0, "delta": {"type": "text_delta", "text": text}}),
            ),
            ("content_block_stop", serde_json::json!({"index": 0})),
        ]);
    }
    events.extend([
        (
            "message_delta",
            serde_json::json!({
                "delta": {"stop_reason": stop_reason},
                    "usage": {"output_tokens": output_tokens, "thinking_tokens": thinking_tokens},
            }),
        ),
        ("message_stop", serde_json::json!({})),
    ]);
    let body = events
        .into_iter()
        .map(|(event, data)| format!("event: {event}\ndata: {data}\n\n"))
        .collect::<String>();
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_string(body)
}

#[tokio::test]
async fn round_continues_after_empty_automatic_summary_only_when_context_still_fits() {
    let _env = isolate_prompt_safe_env_cache().await;
    for (forced, over_limit) in [(false, false), (false, true), (true, false)] {
        let (provider, calls) = bounded_compression_llm(BoundedFailureMode::Empty);
        let mut config = message_summary_config(provider);
        let directory = tempfile::tempdir().unwrap();
        config.app_data_dir = Some(directory.path().to_path_buf());
        let mut session = message_summary_session();
        session.force_manual_compression = forced.then(String::new);
        session.token_usage = Some(pressure_usage(30_000, 32_000));
        if over_limit {
            session.messages[1].content = "detail ".repeat(32_000);
        }
        let before = archive_state(&session);
        let result = prepare_round_context(
            &mut session,
            &config,
            "test-model",
            "message-summary-1827",
            &[],
            &noop_llm(),
            None,
        )
        .await;
        if forced || over_limit {
            assert!(
                matches!(result, Err(AgentError::EmptyContextSummary)),
                "{result:?}"
            );
        } else {
            let prepared = result.unwrap().prepared_context;
            assert!(!prepared.truncation_occurred);
            assert_eq!(
                prepared
                    .messages
                    .iter()
                    .map(|message| &message.id)
                    .collect::<Vec<_>>(),
                session
                    .messages
                    .iter()
                    .map(|message| &message.id)
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert_eq!(archive_state(&session), before);
        assert!(session.conversation_summary.is_none());
        assert!(session.compression_events.is_empty());
    }
}

#[tokio::test]
async fn missing_messages_summary_limit_defers_only_automatic_compression_that_still_fits() {
    const SUMMARY_MODEL: &str = "messages-summary-without-output-limit";
    let _env = isolate_prompt_safe_env_cache().await;
    let directory = tempfile::tempdir().unwrap();
    for (forced, over_limit) in [(false, false), (false, true), (true, false)] {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "data": [{"id": SUMMARY_MODEL}]
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/messages"))
            .respond_with(ResponseTemplate::new(400))
            .expect(0)
            .mount(&server)
            .await;
        let provider = bamboo_llm::AnthropicProvider::new("test-key")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap());
        let mut config = message_summary_config(Arc::new(provider));
        config.app_data_dir = Some(directory.path().to_path_buf());
        config.summarization_model_name = Some(SUMMARY_MODEL.into());

        let mut session = message_summary_session();
        session.force_manual_compression = forced.then(String::new);
        session.token_usage = Some(pressure_usage(30_000, 32_000));
        if over_limit {
            session.messages[1].content = "detail ".repeat(32_000);
        }
        let before = archive_state(&session);
        let (events, mut observed) = tokio::sync::mpsc::channel(32);
        let result = prepare_round_context(
            &mut session,
            &config,
            "test-model",
            "message-summary-1827",
            &[],
            &noop_llm(),
            Some((&events, &CancellationToken::new())),
        )
        .await;
        if forced || over_limit {
            let error = result.unwrap_err();
            assert!(
                matches!(&error, AgentError::ContextSummaryOutputLimitMissing { model } if model == SUMMARY_MODEL),
                "{error}"
            );
            assert!(error.to_string().contains("max_output_tokens"), "{error}");
        } else {
            let prepared = result.unwrap().prepared_context;
            assert!(!prepared.truncation_occurred);
            assert_eq!(
                prepared
                    .messages
                    .iter()
                    .map(|message| &message.id)
                    .collect::<Vec<_>>(),
                session
                    .messages
                    .iter()
                    .map(|message| &message.id)
                    .collect::<Vec<_>>(),
            );
        }
        let mut deferred = false;
        while let Ok(event) = observed.try_recv() {
            if matches!(event, AgentEvent::ContextCompressionStatus { status, .. }
                if status == "deferred_missing_output_limit")
            {
                deferred = true;
            }
        }
        assert_eq!(deferred, !forced && !over_limit);
        assert_eq!(archive_state(&session), before);
        assert!(session.conversation_summary.is_none());
        assert!(session.compression_events.is_empty());
    }
}

#[tokio::test]
async fn chat_message_summary_empty_reduce_reports_failure_and_preserves_persisted_history() {
    for effort in [None, Some(bamboo_domain::ReasoningEffort::Low)] {
        assert_chat_failed_reduce_preserves_history(effort, false).await;
    }
}

#[tokio::test]
async fn chat_message_summary_clipped_reduce_preserves_persisted_history() {
    assert_chat_failed_reduce_preserves_history(Some(bamboo_domain::ReasoningEffort::High), true)
        .await;
}

async fn assert_chat_failed_reduce_preserves_history(
    effort: Option<bamboo_domain::ReasoningEffort>,
    clipped: bool,
) {
    use bamboo_agent_core::Storage;

    let model = "summary-secondary";
    let mut session = message_summary_session();
    session.messages[1].compressed = true;
    session.conversation_summary = Some(bamboo_domain::ConversationSummary::new(
        "Previous accepted summary",
        1,
        10,
    ));
    let messages = serde_json::to_value(&session.messages).unwrap();
    let summary = serde_json::to_value(&session.conversation_summary).unwrap();
    let pending = session.force_manual_compression.clone();

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "data": [{"id": model, "max_input_tokens": 16_000, "max_output_tokens": 2_000}],
        })))
        .expect(1)
        .mount(&server)
        .await;
    let calls = AtomicUsize::new(0);
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(
            move |_: &Request| match calls.fetch_add(1, Ordering::Relaxed) {
                0 => chat_summary_stream("The chosen design is recorded."),
                1 if clipped => chat_completion_stream(
                    serde_json::json!({"content": "A partial summary that ends mid-sentence"}),
                    "length",
                ),
                1 => chat_completion_stream(
                    serde_json::json!({"reasoning_content": "Reasoning without a summary"}),
                    "stop",
                ),
                _ => ResponseTemplate::new(400).set_body_string(
                    "Unexpected retry after the model returned an unusable summary",
                ),
            },
        )
        .expect(2)
        .mount(&server)
        .await;

    let directory = tempfile::tempdir().unwrap();
    tokio::fs::write(
        directory.path().join("model_limits.json"),
        serde_json::to_vec(&serde_json::json!([{
            "model_pattern": model,
            "max_context_tokens": 32_000,
            "max_output_tokens": 1_000,
        }]))
        .unwrap(),
    )
    .await
    .unwrap();
    let storage = Arc::new(
        bamboo_storage::SessionStoreV2::new(directory.path().to_path_buf())
            .await
            .unwrap(),
    );
    storage.save_session(&session).await.unwrap();
    let provider = bamboo_llm::OpenAIProvider::new("test-key")
        .with_base_url(server.uri())
        .with_client(reqwest::Client::builder().no_proxy().build().unwrap());
    let mut target = bamboo_domain::ProviderModelRef::new("openai", model);
    target.reasoning_effort = effort;
    let resolved = bamboo_llm::ResolvedModel::from_ref(Arc::new(provider), &target);
    let mut config = message_summary_config(resolved.provider);
    config.app_data_dir = Some(directory.path().to_path_buf());
    config.summarization_model_name = Some(resolved.model_name);
    config.persistence = Some(Arc::new(bamboo_storage::LockedSessionStore::new(
        storage.clone(),
    )));
    let (event_tx, mut events) = tokio::sync::mpsc::channel(16);
    let error = run_message_summary_with_events(&mut session, &config, Some(&event_tx))
        .await
        .unwrap_err();
    assert!(matches!(error, AgentError::EmptyContextSummary));
    drop(event_tx);
    let mut last_status = None;
    while let Some(event) = events.recv().await {
        match event {
            AgentEvent::ContextCompressionStatus { status, .. } => last_status = Some(status),
            AgentEvent::ContextSummarized { .. } => panic!("An unusable summary was committed"),
            _ => {}
        }
    }
    assert_eq!(last_status.as_deref(), Some("failed_empty_summary"));
    let saved = storage.load_session(&session.id).await.unwrap().unwrap();

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3, "one catalog lookup and two completions");
    let bodies = requests
        .iter()
        .filter(|request| {
            request.method.as_str() == "POST" && request.url.path() == "/chat/completions"
        })
        .map(|request| request.body_json::<serde_json::Value>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(bodies.len(), 2, "one map and one failed reduce completion");
    let (limit, other_limit) = if effort.is_some() {
        ("max_completion_tokens", "max_tokens")
    } else {
        ("max_tokens", "max_completion_tokens")
    };
    let expected_effort = effort.map(|value| serde_json::json!(value.as_str()));
    for body in &bodies {
        assert_eq!(body["model"], model);
        assert_eq!(body.get("reasoning_effort"), expected_effort.as_ref());
        assert!(body[limit]
            .as_u64()
            .is_some_and(|tokens| (1..=1_000).contains(&tokens)));
        assert!(body.get(other_limit).is_none());
        assert!(body.get("enable_thinking").is_none());
    }
    assert_eq!(session.force_manual_compression, pending);
    for state in [&session, &saved] {
        assert_eq!(serde_json::to_value(&state.messages).unwrap(), messages);
        assert_eq!(
            serde_json::to_value(&state.conversation_summary).unwrap(),
            summary
        );
        assert!(state.compression_events.is_empty());
    }
}

fn chat_summary_stream(text: &str) -> ResponseTemplate {
    chat_completion_stream(serde_json::json!({"content": text}), "stop")
}

fn chat_completion_stream(delta: serde_json::Value, finish_reason: &str) -> ResponseTemplate {
    let chunk = serde_json::json!({
        "choices": [{"delta": delta, "finish_reason": finish_reason}],
    });
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_string(format!("data: {chunk}\n\ndata: [DONE]\n\n"))
}

#[tokio::test]
async fn message_summary_save_failure_does_not_publish_the_archive() {
    let mut session = message_summary_session();
    let before = archive_state(&session);
    let (provider, _) = prompt_capture_llm();
    let mut config = message_summary_config(provider);
    config.persistence = Some(RetrievalCheckpointPersistence::failing().0);
    let error = run_message_summary(&mut session, &config)
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("message-summary checkpoint failed"));
    assert_eq!(archive_state(&session), before);
    assert!(session.conversation_summary.is_none());
    assert!(session.compression_events.is_empty());
    assert!(session.force_manual_compression.is_some());
    assert!(session
        .metadata
        .contains_key("responses.previous_response_id"));
}

#[tokio::test]
async fn automatic_message_summary_keeps_a_paired_pinned_batch_in_the_next_request() {
    let mut session = message_summary_session();
    session.force_manual_compression = None;
    session.messages[3].content = "old unpinned tool output ".repeat(12_000);
    let mut discovery = Message::assistant(
        "Pinned assistant prose",
        Some(vec![ToolCall {
            id: "pinned-discovery".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "discover_capabilities".into(),
                arguments: "{}".into(),
            },
        }]),
    );
    discovery.never_compress = true;
    let result = Message::tool_result("pinned-discovery", "Pinned discovery output");
    let pinned = [discovery, result];
    session.messages.splice(4..4, pinned.clone());
    let (provider, summary_requests) = prompt_capture_llm();
    let config = message_summary_config(provider);

    assert!(maybe_apply_host_context_compression(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &[],
        &noop_llm(),
        None,
        "pre-turn",
    )
    .await
    .unwrap());
    assert_eq!(session.compression_events.len(), 1);
    assert!(session.messages[2..4]
        .iter()
        .all(|message| message.compressed));
    let summary = serde_json::to_string(&*summary_requests.lock().unwrap()).unwrap();
    assert!(summary.contains("OLDER_USER_PROSE"));
    for message in &pinned {
        assert!(!summary.contains(&message.content));
    }

    let prepared = prepare_round_context(
        &mut session,
        &config,
        "test-model",
        "message-summary-1827",
        &[],
        &noop_llm(),
        None,
    )
    .await
    .unwrap();
    let tool_rows = prepared
        .prepared_context
        .messages
        .iter()
        .filter(|message| message.role == Role::Tool || message.tool_calls.is_some())
        .collect::<Vec<_>>();
    assert_eq!(
        serde_json::to_value(tool_rows).unwrap(),
        serde_json::to_value(pinned).unwrap()
    );
}

#[tokio::test]
async fn message_summary_runs_for_automatic_pressure_and_critical_overflow() {
    for critical_overflow in [false, true] {
        let mut session = message_summary_session();
        session.force_manual_compression = None;
        session
            .messages
            .iter_mut()
            .find(|message| message.role == Role::Tool)
            .unwrap()
            .content = "tool output ".repeat(20_000);
        let (provider, _) = prompt_capture_llm();
        let config = message_summary_config(provider);
        let applied = if critical_overflow {
            force_overflow_context_recovery(
                &mut session,
                &config,
                "test-model",
                "message-summary-1827",
                &[],
                &noop_llm(),
                None,
            )
            .await
        } else {
            maybe_apply_host_context_compression(
                &mut session,
                &config,
                "test-model",
                "message-summary-1827",
                &[],
                &noop_llm(),
                None,
                "pre-turn",
            )
            .await
        };
        assert!(applied.unwrap());
        assert_eq!(
            session.compression_events.last().unwrap().kind,
            bamboo_domain::CompressionEventKind::MessageSummary
        );
        assert!(session
            .messages
            .iter()
            .filter(|message| !message.compressed)
            .all(|message| message.role != Role::Tool && message.tool_calls.is_none()));
    }
}

#[path = "compaction_replay.rs"]
mod compaction_replay;

#[path = "recovery.rs"]
mod recovery;

#[tokio::test]
async fn exact_prose_preserves_order_sources_and_work_without_a_paid_merge() {
    let mut session = message_summary_session();
    session.messages[1] = bamboo_domain::SessionMessageEnvelope::user_input(
        &session.id,
        "约束[发布] 请等我审批后再发布。",
    )
    .to_provider_message()
    .unwrap();
    session.messages[3].content = "PRIVATE_TOOL_RESULT ".repeat(2400);
    let mut baseline = session.clone();
    let original = session.messages.clone();
    let (provider, requests) = bounded_compression_llm(BoundedFailureMode::None);
    let mut config = message_summary_config(provider);
    assert!(run_message_summary(&mut session, &config).await.unwrap());
    let event = session.compression_events.last().unwrap();
    assert_eq!(
        (
            event.summarization_map_calls,
            event.summarization_reduce_calls
        ),
        (0, 0)
    );
    assert!(event.model_used.is_none());
    assert!(event.quality.is_none() && event.projection.is_some());
    assert!(matches!(
        session
            .conversation_summary
            .as_ref()
            .unwrap()
            .version_info
            .as_ref()
            .unwrap()
            .origin,
        bamboo_domain::SummaryOrigin::Exact
    ));
    assert!(requests.lock().unwrap().is_empty());
    let text = &session.conversation_summary.as_ref().unwrap().content;
    let mut last = 0;
    for idx in [1, 2, 4] {
        let position = text.find(&original[idx].id).unwrap();
        assert!(position > last);
        assert!(text.contains(&original[idx].content));
        last = position;
    }
    assert!(!text.contains("PRIVATE_"));
    assert!(!text.contains("CURRENT_USER_REQUEST"));
    assert!(!session.messages.last().unwrap().compressed);
    assert!(
        session.token_usage.as_ref().unwrap().total_tokens
            <= session
                .token_budget
                .as_ref()
                .unwrap()
                .compression_target_context_tokens()
    );
    config.compression_instructions = Some("Use a custom output format".into());
    assert!(run_message_summary(&mut baseline, &config).await.unwrap());
    assert_eq!(requests.lock().unwrap().len(), 2);
    let baseline_event = baseline.compression_events.last().unwrap();
    assert_eq!(
        (
            baseline_event.summarization_map_calls,
            baseline_event.summarization_reduce_calls
        ),
        (1, 1)
    );
}

#[tokio::test]
async fn exact_prose_never_promotes_an_unverified_user_or_clips_a_long_message() {
    for verified in [false, true] {
        let mut session = message_summary_session();
        session.messages[3].content = "PRIVATE_TOOL_RESULT ".repeat(2400);
        if verified {
            session.messages[1] = bamboo_domain::SessionMessageEnvelope::user_input(
                &session.id,
                "long request ".repeat(320),
            )
            .to_provider_message()
            .unwrap();
        }
        let before = archive_state(&session);
        let (provider, requests) = bounded_compression_llm(BoundedFailureMode::Call(1));
        assert!(
            run_message_summary(&mut session, &message_summary_config(provider))
                .await
                .is_err()
        );
        assert_eq!(requests.lock().unwrap().len(), 1);
        assert_eq!(archive_state(&session), before);
        assert!(session.conversation_summary.is_none());
    }
}

#[tokio::test]
async fn background_exact_prose_is_adopted_without_paying_for_a_reduction() {
    check_background_exact(ExactChange::Append).await;
}

#[tokio::test]
async fn background_exact_prose_rechecks_source_route_instructions_and_complete_input() {
    for change in [
        ExactChange::Edit,
        ExactChange::Route,
        ExactChange::Instructions,
        ExactChange::OverBudget,
    ] {
        check_background_exact(change).await;
    }
}

#[derive(Clone, Copy, Debug)]
enum ExactChange {
    Append,
    Edit,
    Route,
    Instructions,
    OverBudget,
}

async fn check_background_exact(change: ExactChange) {
    let mut session = automatic_message_summary_session();
    if matches!(change, ExactChange::OverBudget) {
        // Queue an advisory checkpoint with enough room for a later turn
        // that exceeds the compression target but still fits the live request.
        session.messages[3].content = "tool output ".repeat(1_500);
        session.force_manual_compression = Some(String::new());
    }
    session.messages[1] = bamboo_domain::SessionMessageEnvelope::user_input(
        &session.id,
        "Keep the working tree intact. Wait for approval.",
    )
    .to_provider_message()
    .unwrap();
    let id = session.id.clone();
    let provider = Arc::new(GatedBackgroundSummary::default());
    provider.release.add_permits(1);
    let route = Arc::new(AtomicBool::new(false));
    let mut config = message_summary_config(provider.clone());
    let changed = route.clone();
    let model = provider.clone();
    config.auxiliary_model_resolver = Some(Arc::new(move || AuxiliaryModelConfig {
        summarization_model_name: Some("summary-model-763".into()),
        summarization_model_provider: Some(model.clone()),
        summarization_route_digest: Some([u8::from(changed.load(Ordering::Relaxed)); 32]),
        ..Default::default()
    }));
    let jobs = crate::runtime::context_compaction::BackgroundMessageSummaries::default();
    config.background_message_summaries = Some(jobs.clone());
    let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
    config.persistence = Some(persistence);
    let llm = noop_llm();
    prepare_round_context(&mut session, &config, "test-model", &id, &[], &llm, None)
        .await
        .unwrap();
    wait_for_background_result(&jobs, &session).await;
    assert!(checkpoints.lock().unwrap().is_empty());
    assert!(session.conversation_summary.is_none());
    assert!(session.compression_events.is_empty());
    assert_eq!(provider.requests.lock().unwrap().len(), 0);
    match change {
        ExactChange::Append => session.add_message(Message::user("Later request")),
        ExactChange::Edit => session.messages[1].content = "Edited after admission".into(),
        ExactChange::Instructions => {
            config.compression_instructions = Some("Use a custom format".into())
        }
        ExactChange::Route => route.store(true, Ordering::Relaxed),
        ExactChange::OverBudget => {
            let range = config
                .context_management
                .apply_compression_policy(session.token_budget.clone().unwrap())
                .compression_thresholds();
            session.add_message(Message::user(
                " later".repeat(range.target_tokens as usize + 100),
            ));
        }
    }
    let before = archive_state(&session);
    prepare_round_context(&mut session, &config, "test-model", &id, &[], &llm, None)
        .await
        .unwrap();
    assert_eq!(provider.requests.lock().unwrap().len(), 0, "{change:?}");
    if !matches!(change, ExactChange::Append) {
        assert_eq!(archive_state(&session), before, "{change:?}");
        assert!(session.conversation_summary.is_none(), "{change:?}");
        assert!(
            checkpoints
                .lock()
                .unwrap()
                .iter()
                .all(|s| s.compression_events.is_empty()),
            "{change:?}"
        );
        return;
    }
    assert!(!session.messages.last().unwrap().compressed);
    assert_eq!(checkpoints.lock().unwrap().len(), 1);
    assert_eq!(session.compression_events.len(), 1);
    let event = &session.compression_events[0];
    assert_eq!(
        (
            event.summarization_map_calls,
            event.summarization_reduce_calls
        ),
        (0, 0)
    );
    assert!(event.model_used.is_none() && event.projection.is_some());
    let summary = session.conversation_summary.as_ref().unwrap();
    assert!(matches!(
        summary.version_info.as_ref().unwrap().origin,
        bamboo_domain::SummaryOrigin::Exact
    ));
    assert!(summary.content.contains("Wait for approval."));
    assert!(!summary.content.contains("Later request"));
    assert!(!summary.content.contains("tool output"));
}

#[tokio::test]
async fn idle_segment_warmup_is_optional_cancellable_and_only_supplies_history_maps() {
    use crate::runtime::runner::round_lifecycle::segment_warmup::{
        on_success, on_success_with_slots,
    };
    // Unrelated foreground tests can legitimately keep the process-wide
    // pair busy for the entire speculation window.
    static SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
    use bamboo_domain::storage::{Storage, SummarySegmentScope};
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        bamboo_storage::SessionStoreV2::new(dir.path().into())
            .await
            .unwrap(),
    );
    let mut session = automatic_message_summary_session();
    session.messages[1]
        .content
        .push_str(&" already completed".repeat(1500));
    session.messages[3].content = "PRIVATE_TOOL_RESULT ".repeat(350);
    let budget = session.token_budget.clone().unwrap();
    let trigger = budget.compression_thresholds().trigger_tokens;
    session.token_usage = Some(bamboo_domain::TokenBudgetUsage {
        context_pressure: budget.context_pressure(trigger - 1),
        ..Default::default()
    });
    session.set_last_run_status("completed");
    store.save_session(&session).await.unwrap();
    let scope = SummarySegmentScope::for_session(&session).unwrap();
    let provider = Arc::new(GatedBackgroundSummary::default());
    let mut config = message_summary_config(provider.clone());
    config.storage = Some(store.clone());
    config.persistence = Some(RetrievalCheckpointPersistence::succeeding().0);
    let route = provider.clone();
    config.auxiliary_model_resolver = Some(Arc::new(move || AuxiliaryModelConfig {
        summarization_model_name: Some("summary-model-763".into()),
        summarization_model_provider: Some(route.clone()),
        summarization_route_digest: Some([7; 32]),
        ..Default::default()
    }));
    assert!(on_success(&config).is_none());
    config.segment_warmups = Some(Default::default());
    config.context_management.strategy = ContextManagementStrategy::RetrievalWindow;
    assert!(on_success(&config).is_none());
    config.context_management.strategy = ContextManagementStrategy::MessageSummary;
    let stop = CancellationToken::new();
    let schedule = || on_success_with_slots(&config, &SLOTS).unwrap()(&session, &stop);
    schedule();
    schedule();
    tokio::time::timeout(Duration::from_secs(8), provider.started.notified())
        .await
        .unwrap();
    assert_eq!(provider.requests.lock().unwrap().len(), 1);
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(3), provider.dropped.notified())
        .await
        .unwrap();
    assert!(store
        .load_summary_segments(&scope)
        .await
        .unwrap()
        .is_empty());
    provider.release.add_permits(1);
    on_success_with_slots(&config, &SLOTS).unwrap()(&session, &CancellationToken::new());
    tokio::time::timeout(Duration::from_secs(8), async {
        while store
            .load_summary_segments(&scope)
            .await
            .unwrap()
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(provider.requests.lock().unwrap().len(), 2);
    let saved = store.load_session(&session.id).await.unwrap().unwrap();
    assert!(saved.conversation_summary.is_none() && saved.compression_events.is_empty());
    session.force_manual_compression = Some(String::new());
    provider.release.add_permits(1);
    assert!(run_message_summary(&mut session, &config).await.unwrap());
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests.last().unwrap()[0]
        .content
        .contains("final reduce stage"));
    assert!(!requests
        .iter()
        .flatten()
        .any(|r| r.content.contains("PRIVATE_TOOL_RESULT")));
}

#[tokio::test]
async fn generated_message_summary_checks_canonical_evidence_before_commit() {
    let mut session = message_summary_session();
    session.messages[1] = bamboo_domain::SessionMessageEnvelope::user_input(
        &session.id,
        "Project REDWOOD-509. Do not publish.",
    )
    .to_provider_message()
    .unwrap();
    session.messages[3].content = "TOOL-222".to_owned();
    let (provider, requests) = bounded_compression_llm(BoundedFailureMode::None);
    let config = message_summary_config(provider);
    let (send, received) = tokio::sync::mpsc::channel(64);
    assert!(
        run_message_summary_with_events(&mut session, &config, Some(&send))
            .await
            .unwrap()
    );
    assert_summary_receipt(received, &session);
    let body = &session.conversation_summary.as_ref().unwrap().content;
    assert!(body.contains("REDWOOD-509") && body.contains("Do not publish."));
    assert!(!body.contains("TOOL-222"));
    let event = session.compression_events.last().unwrap();
    let projection = event.projection.unwrap();
    // Tiny forced summaries can cost more than the original window.
    assert!(
        projection.after > projection.before && projection.before > 0,
        "{projection:?}"
    );
    assert_eq!(event.quality.as_ref().unwrap().recovered, 1);
    assert_eq!(event.quality.as_ref().unwrap().missing, 0);
    assert_eq!(
        event.actual_summary_tokens,
        bamboo_compression::TokenCounter::count_text(
            &bamboo_compression::TiktokenTokenCounter::default(),
            body
        )
    );
    assert_eq!(requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn full_summary_includes_original_user_code_without_touching_retained_rows() {
    let mut session = bounded_compression_session("full-evidence");
    let old = session.messages[1].content.clone();
    session.messages[1] = bamboo_domain::SessionMessageEnvelope::user_input(
        &session.id,
        format!("Track CEDAR-713. {old}"),
    )
    .to_provider_message()
    .unwrap();
    let id = session.messages[1].id.clone();
    let protected = session
        .messages
        .iter()
        .position(|m| m.content.contains("LATEST_PROTECTED_763_39"))
        .unwrap();
    session.messages[protected] = bamboo_domain::SessionMessageEnvelope::user_input(
        &session.id,
        "Keep LIVE-904 outside the summary.",
    )
    .to_provider_message()
    .unwrap();
    session.messages[protected].never_compress = true;
    let (provider, requests) = bounded_compression_llm(BoundedFailureMode::None);
    let config = bounded_compression_config(provider);
    assert!(maybe_apply_host_context_compression(
        &mut session,
        &config,
        "main-model-763",
        "full-evidence",
        &[],
        &noop_llm(),
        None,
        "pre-turn"
    )
    .await
    .unwrap());
    let saved = &session.conversation_summary.as_ref().unwrap().content;
    assert!(saved.contains("CEDAR-713") && saved.contains(&id));
    assert!(!saved.contains("LIVE-904"));
    let event = session.compression_events.last().unwrap();
    let projection = event.projection.unwrap();
    assert!(projection.before > projection.after);
    assert_eq!(event.quality.as_ref().unwrap().recovered, 1);
    assert_eq!(event.quality.as_ref().unwrap().missing, 0);
    assert_eq!(event.kind, bamboo_domain::CompressionEventKind::Summary);
    assert_eq!(
        event.actual_summary_tokens,
        bamboo_compression::TokenCounter::count_text(
            &bamboo_compression::TiktokenTokenCounter::default(),
            saved
        )
    );
    assert_eq!(
        requests.lock().unwrap().len(),
        (event.summarization_map_calls + event.summarization_reduce_calls) as usize
    );
}

#[test]
fn a_replacement_with_the_same_request_cost_cannot_authorize_an_old_preview() {
    let changed = Arc::new(AtomicBool::new(false));
    let live: Arc<dyn LLMProvider> = Arc::new(LiveSummaryProjectionRoute {
        on_replacement: changed.clone(),
        original: Arc::new(OversizedSummaryProjection::default()),
        replacement: Arc::new(OversizedSummaryProjection::default()),
    });
    let preview = super::super::PrimarySummaryProjectionRoute::capture(&live).unwrap();
    assert!(preview.is_current(&live));
    changed.store(true, Ordering::SeqCst);
    assert!(!preview.is_current(&live));
}

#[tokio::test]
async fn rejected_summary_preserves_supervisor_links_approval_and_delivery() {
    use bamboo_domain::{
        pending_permission_occurrence, ProjectId, SessionAuthorityIdentity, SessionMessageId,
        SupervisorManagedLink, SupervisorManagementState, DEFAULT_SUPERVISOR_SESSION_ID as SID,
    };
    let mut session = automatic_message_summary_session();
    session.id = SID.into();
    session.root_session_id = SID.into();
    let incarnation_id = uuid::Uuid::new_v4();
    session.authority_identity = SessionAuthorityIdentity::Supervisor { incarnation_id };
    let project = ProjectId::new();
    let management = SupervisorManagementState {
        schema_version: 1,
        incarnation_id,
        revision: 1,
        allowed_projects: [project.clone()].into(),
        links: [(
            "managed-session".to_owned(),
            SupervisorManagedLink {
                enabled: true,
                revision: 1,
                target_created_at: session.created_at,
                target_project_id: project,
                target_metadata_version: 1,
            },
        )]
        .into(),
        observers: Default::default(),
        subscriptions: Default::default(),
    };
    management.validate(incarnation_id).unwrap();
    session.supervisor_management = Some(management.clone());
    let delivery = SessionMessageId::new();
    session
        .session_inbox_admission_mut()
        .record(delivery.clone(), 7);
    let receipt = session
        .session_inbox_admission()
        .unwrap()
        .receipt_for(delivery.as_str())
        .unwrap();
    session
        .messages
        .iter_mut()
        .find(|m| m.role == Role::Tool)
        .unwrap()
        .metadata =
        Some(serde_json::json!({"permission_request":{"request_generation":"approval-1"}}));
    session.set_pending_question(
        "private-tool-call".into(),
        "permission".into(),
        "Allow?".into(),
        vec!["Yes".into(), "No".into()],
        false,
    );
    let approval = pending_permission_occurrence(&session).unwrap();
    // Pending permissions make the tool protocol ineligible before generation.
    // A separate ready snapshot reaches the late full-request rejection.
    for pending in [true, false] {
        let mut session = session.clone();
        if !pending {
            session.clear_pending_question();
        }
        let before = serde_json::to_value(&session.messages).unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let mut config = message_summary_config(Arc::new(OversizedCompletedSummary {
            requests: requests.clone(),
            oversized: AtomicBool::new(false),
            last_effort: Mutex::new(None),
        }));
        let registry = crate::runtime::context_compaction::ContextCompactions::default();
        config.context_compactions = Some(registry.clone());
        let primary: Arc<dyn LLMProvider> = Arc::new(OversizedSummaryProjection::default());
        let budget = session.token_budget.clone().unwrap();
        let result = maybe_apply_summary_context_compression_with_budget(
            &mut session,
            &config,
            "test-model",
            SID,
            &[],
            &primary,
            &budget,
            None,
            "pre-turn",
            None,
            None,
            None,
            &Default::default(),
        )
        .await
        .unwrap();
        assert!(!result);
        if pending {
            assert_eq!(requests.load(Ordering::Relaxed), 0);
            assert_eq!(
                pending_permission_occurrence(&session),
                Some(approval.clone())
            );
        } else {
            assert!(requests.load(Ordering::Relaxed) > 0);
            let last = serde_json::to_value(registry.last(&session)).unwrap();
            assert_eq!(last["recovery"]["reason"], "above_target", "{last}");
        }
        assert_eq!(serde_json::to_value(&session.messages).unwrap(), before);
        assert_eq!(session.supervisor_management, Some(management.clone()));
        assert_eq!(
            session
                .session_inbox_admission()
                .unwrap()
                .receipt_for(delivery.as_str()),
            Some(receipt.clone())
        );
        assert!(session.conversation_summary.is_none() && session.compression_events.is_empty());
    }
}

#[tokio::test]
async fn one_turn_decision_survives_repreparation_and_concurrent_overflow() {
    use super::super::{
        prepare_round_context_with_summary_deadline, RecoveryAction, RoundPreparation,
    };
    use crate::runtime::context_compaction::ContextCompactions;
    use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID as SID};
    struct ConcurrentAppend;
    #[async_trait::async_trait]
    impl RuntimeSessionPersistence for ConcurrentAppend {
        async fn save_runtime_session(&self, _: &mut Session) -> io::Result<()> {
            panic!("must not publish a stale archive")
        }
        async fn checkpoint_runtime_session(&self, session: &mut Session) -> io::Result<()> {
            session.add_message(Message::assistant(" suffix".repeat(40_000), None));
            session.add_message(Message::user("new note"));
            Ok(())
        }
    }
    for decision in [RecoveryAction::Continue, RecoveryAction::CompressLess] {
        let mut session = automatic_message_summary_session();
        session.id = SID.into();
        session.root_session_id = SID.into();
        session.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let original = session.clone();
        let provider = Arc::new(GatedBackgroundSummary {
            output: " evidence".repeat(12_000),
            ..Default::default()
        });
        let mut config = message_summary_config(provider.clone());
        let registry = ContextCompactions::default();
        config.context_compactions = Some(registry.clone());
        config.persistence = Some(Arc::new(ConcurrentAppend));
        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let primary = noop_llm();
        let round = RoundPreparation::default();
        let result = {
            let prepare = prepare_round_context_with_summary_deadline(
                &mut session,
                &config,
                "test-model",
                SID,
                &[],
                &primary,
                Some((&tx, &cancel)),
                &round,
            );
            tokio::pin!(prepare);
            let choose = async {
                provider.started.notified().await;
                let attempt = registry.current(SID).unwrap();
                assert!(attempt.respond(&original, RecoveryAction::Watch));
                provider.release.add_permits(32);
                while let Some(event) = rx.recv().await {
                    if matches!(event,AgentEvent::ContextCompressionStatus{status,..} if status=="awaiting_recovery")
                    {
                        assert!(attempt.respond(&original, decision));
                        return;
                    }
                }
                panic!("decision was not offered")
            };
            tokio::select! {
                result=&mut prepare=>panic!("preparation ended without a decision: {result:?}"),
                _=choose=>prepare.await,
                _=tokio::time::sleep(std::time::Duration::from_secs(30))=>panic!("no decision"),
            }
        };
        assert!(round.deadline.requires_intact_input());
        assert!(session.compression_events.is_empty());
        let calls = provider.requests.lock().unwrap().len();
        assert!(calls > 0);
        if decision == RecoveryAction::CompressLess {
            assert_eq!(session.messages.last().unwrap().content, "new note");
            assert!(
                matches!(&result, Err(AgentError::Budget(detail)) if !detail.contains("interrupted")),
                "{result:?}"
            );
            let last = serde_json::to_value(registry.last(&session)).unwrap();
            assert_eq!(last["recovery"]["dispatch"], "cannot_fit", "{last}");
        } else {
            assert!(!result.unwrap().prepared_context.truncation_occurred);
            // Contract holds without any pressure history or exact memo.
            config.context_compactions = None;
            config.automatic_message_summary_no_progress.lock().take();
            let again = prepare_round_context_with_summary_deadline(
                &mut session,
                &config,
                "test-model",
                SID,
                &[],
                &primary,
                Some((&tx, &cancel)),
                &round,
            )
            .await
            .unwrap();
            assert!(!again.prepared_context.truncation_occurred);
            assert_eq!(provider.requests.lock().unwrap().len(), calls);
        }
    }
}
