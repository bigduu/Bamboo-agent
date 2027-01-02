use crate::types::{ProviderUsageReplacement, ProviderUsageSnapshot};
use bamboo_domain::ProviderProtocol;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};

mod attribution;
pub use attribution::RequestStage;
mod chat_input;
mod events;
mod output_limit;
mod prompt_lines;
mod single_answer;
mod stream_retry;
mod usage;

pub use chat_input::ChatInput;
pub use output_limit::{
    is_output_token_limit, OutputLimitRecovery, OUTPUT_LIMIT_CONVERGENCE_HINT,
    OUTPUT_LIMIT_TRUNCATED_TOOL_HINT,
};
pub(crate) use output_limit::{required_messages_output_limit, OutputLimitRecoveryControls};

pub const REASONING_REPETITION_FINISH_REASON: &str = "reasoning_repetition";

/// Request-scoped, payload-free completion diagnostics. Provider strings are
/// untrusted: only recognized reason codes are retained, never arbitrary text.
#[derive(Debug, Clone, Default)]
pub struct CompletionDiagnostics {
    pub(crate) masking_conversation: Option<crate::masking::Conversation>,
    state: Arc<Mutex<CompletionDiagnosticState>>,
    mode: Mode,
    model_window_limit: Option<u32>,
    provider_default_output: bool,
    tools_disabled: bool,
    measure_chat_input: bool,
    prompt_lines: Option<Arc<prompt_lines::PromptLines>>,
}

#[derive(Debug, Clone, Copy, Default)]
enum Mode {
    #[default]
    Standard,
    SingleAnswer,
    AgentRound {
        recovery: Option<OutputLimitRecovery>,
        private_retry: bool,
    },
}

#[derive(Debug, Default)]
struct CompletionDiagnosticState {
    attribution: Option<attribution::Attribution>,
    transport_attempted: Option<bool>,
    answer: single_answer::SingleAnswer,
    chat_input: Option<ChatInput>,
    gemini_decode_counts: Option<(u64, u64)>,
    finish_reason: Option<&'static str>,
    messages_stopped: bool,
    provider_tool_seen: bool,
    replay: stream_retry::ReplayState,
    responses_incomplete_with_client_items_only: bool,
    response_progress_seen: bool,
    repeated_reasoning_tokens: u64,
    pending_usage: Option<(ProviderProtocol, ProviderUsageReplacement)>,
    observed_provider_usage: Option<ProviderUsageSnapshot>,
    compatible_messages: bool,
    endpoint: Option<&'static str>,
    changed_protocol: bool,
    output_limit: Option<u64>,
    recovery_controls: Option<OutputLimitRecoveryControls>,
}

tokio::task_local! {
    static COMPLETION_DIAGNOSTICS: CompletionDiagnostics;
}

/// Scope diagnostics to the inline construction of one provider stream.
/// Built-in adapters capture this handle in their stream parser. Diagnostics
/// and usage counters belong to this request alone.
pub async fn scope_completion_diagnostics<F: Future>(
    diagnostics: CompletionDiagnostics,
    future: F,
) -> F::Output {
    COMPLETION_DIAGNOSTICS.scope(diagnostics, future).await
}

pub(crate) fn current_completion_diagnostics() -> Option<CompletionDiagnostics> {
    COMPLETION_DIAGNOSTICS.try_with(Clone::clone).ok()
}

impl CompletionDiagnostics {
    /// An observed transport attempt takes precedence over a later local hold.
    /// A provider without managed transport evidence remains unknown.
    pub fn transport_attempted(&self) -> Option<bool> {
        self.state().transport_attempted
    }

    pub(crate) fn mark_transport_started(&self) {
        let trace = {
            let mut state = self.state();
            state.transport_attempted = Some(true);
            state
                .attribution
                .as_mut()
                .map(attribution::Attribution::start)
        };
        if let Some(trace) = trace {
            trace.record();
        }
    }

    pub(crate) fn mark_privacy_held(&self) {
        self.state().transport_attempted.get_or_insert(false);
    }

    fn state(&self) -> MutexGuard<'_, CompletionDiagnosticState> {
        bamboo_domain::poison::recover_silently(self.state.lock())
    }

    pub(crate) fn for_single_answer() -> Self {
        Self {
            mode: Mode::SingleAnswer,
            ..Self::default()
        }
    }

    pub(crate) fn invalid_single_answer(&self) -> bool {
        self.state().answer.invalid
    }

    pub(crate) fn observes_single_answer(&self) -> bool {
        matches!(self.mode, Mode::SingleAnswer)
    }

    pub fn for_agent_round(recovery: Option<OutputLimitRecovery>) -> Self {
        Self {
            state: Arc::new(Mutex::new(CompletionDiagnosticState {
                attribution: attribution::Attribution::current(),
                ..Default::default()
            })),
            mode: Mode::AgentRound {
                recovery,
                private_retry: false,
            },
            ..Self::default()
        }
    }

    /// Bind placeholders to the authorized engine session, including its
    /// creation time so a recreated session cannot recover an earlier scope.
    pub fn with_masking_conversation(mut self, session: &bamboo_domain::Session) -> Self {
        self.masking_conversation = Some(crate::masking::Conversation::new(session));
        self
    }

    pub fn with_model_window_limit(mut self, limit: Option<u32>) -> Self {
        self.model_window_limit = limit;
        self
    }

    pub fn with_provider_default_output(mut self, enabled: bool) -> Self {
        self.provider_default_output = enabled;
        self
    }

    pub fn with_tools_disabled(mut self, disabled: bool) -> Self {
        self.tools_disabled = disabled;
        self
    }

    pub fn with_private_stream_retry(mut self, enabled: bool) -> Self {
        if let Mode::AgentRound { private_retry, .. } = &mut self.mode {
            *private_retry = enabled;
        }
        self
    }

    pub(crate) fn tools_disabled(&self) -> bool {
        self.tools_disabled
    }

    pub(crate) fn allows_provider_default_output(&self) -> bool {
        self.provider_default_output && !crate::retry::work_request_budget_active()
    }

    pub(crate) fn model_window_limit(&self) -> Option<u32> {
        self.model_window_limit
    }

    pub(crate) fn is_agent_round(&self) -> bool {
        matches!(self.mode, Mode::AgentRound { .. })
    }

    pub(crate) fn mark_compatible_messages(&self) {
        self.state().compatible_messages = true;
    }

    pub fn is_compatible_messages(&self) -> bool {
        self.state().compatible_messages
    }

    pub fn try_stop_for_reasoning_repetition(&self, estimated_tokens: u64) -> bool {
        let mut state = self.state();
        if state.finish_reason.is_some()
            || state.messages_stopped
            || state.response_progress_seen
            || state.provider_tool_seen
        {
            return false;
        }
        state.finish_reason = Some(REASONING_REPETITION_FINISH_REASON);
        state.repeated_reasoning_tokens = estimated_tokens;
        true
    }

    pub fn repeated_reasoning_tokens(&self) -> u64 {
        self.state().repeated_reasoning_tokens
    }

    pub(crate) fn record_response_progress(&self) {
        self.state().response_progress_seen = true;
    }

    pub(crate) fn record_messages_stop(&self) {
        self.state().messages_stopped = true;
    }

    pub(crate) fn record_provider_tool(&self) {
        self.state().provider_tool_seen = true;
    }

    pub fn saw_provider_tool(&self) -> bool {
        self.state().provider_tool_seen
    }

    /// The normalized completion reason, or `unavailable` if none was observed.
    pub fn finish_reason(&self) -> &'static str {
        self.state().finish_reason.unwrap_or("unavailable")
    }
}
