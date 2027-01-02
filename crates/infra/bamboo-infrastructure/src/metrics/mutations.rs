use super::storage::{MetricsResult, MetricsStorage, ToolCallCompletion};
use super::types::{
    ForwardStatus, ForwardTokenDetails, ModelCallPrefixCacheUsage, RoundStatus, SessionStatus,
    TokenUsage, ToolDecision,
};
use chrono::{DateTime, Utc};

/// Maximum ready ordinary mutations dispatched in one connection segment.
pub const MAX_METRICS_BATCH_SIZE: usize = 32;

/// Owned ordinary metrics writes. Payloads remain raw for custom storage backends.
/// Retention, compression and prompt-memory observations retain singleton paths.
#[derive(Debug, Clone)]
pub enum MetricsMutation {
    SessionStarted {
        session_id: String,
        model: String,
        started_at: DateTime<Utc>,
    },
    SessionMessageCount {
        session_id: String,
        message_count: u32,
        updated_at: DateTime<Utc>,
    },
    SessionCompleted {
        session_id: String,
        status: SessionStatus,
        completed_at: DateTime<Utc>,
    },
    RoundStarted {
        round_id: String,
        session_id: String,
        model: String,
        started_at: DateTime<Utc>,
    },
    RoundCompleted {
        round_id: String,
        completed_at: DateTime<Utc>,
        status: RoundStatus,
        usage: TokenUsage,
        prompt_cached_tool_outputs: u32,
        prompt_cached_tool_tokens_saved: u32,
        error: Option<String>,
    },
    ModelCallPrefixCache(ModelCallPrefixCacheUsage),
    ToolDecision {
        round_id: String,
        tool_call_id: String,
        decision: ToolDecision,
    },
    ToolStarted {
        tool_call_id: String,
        round_id: String,
        session_id: String,
        tool_name: String,
        started_at: DateTime<Utc>,
    },
    ToolCompleted {
        tool_call_id: String,
        completion: ToolCallCompletion,
    },
    ExecuteSyncMismatch {
        reason: String,
        occurred_at: DateTime<Utc>,
    },
    ForwardStarted {
        forward_id: String,
        endpoint: String,
        model: String,
        is_stream: bool,
        started_at: DateTime<Utc>,
    },
    ForwardCompleted {
        forward_id: String,
        completed_at: DateTime<Utc>,
        status_code: Option<u16>,
        status: ForwardStatus,
        usage: Option<TokenUsage>,
        token_details: Option<ForwardTokenDetails>,
        error: Option<String>,
    },
}

/// Internal collector writes with a trusted round when it is available.
///
/// The legacy mutation and storage methods still accept unqualified tool IDs.
#[doc(hidden)]
#[derive(Debug)]
pub enum MetricsWrite {
    Ordinary(MetricsMutation),
    ToolStartedInRound {
        tool_call_id: String,
        round_id: String,
        session_id: String,
        tool_name: String,
        started_at: DateTime<Utc>,
    },
    ToolCompletedInRound {
        round_id: String,
        tool_call_id: String,
        completion: ToolCallCompletion,
        /// None for unmeasured calls, including stdin writes and synthetic responses.
        empty_running_poll: Option<bool>,
    },
}

impl MetricsWrite {
    pub(crate) fn into_legacy(self) -> MetricsMutation {
        match self {
            Self::Ordinary(mutation) => mutation,
            Self::ToolStartedInRound {
                tool_call_id,
                round_id,
                session_id,
                tool_name,
                started_at,
            } => MetricsMutation::ToolStarted {
                tool_call_id,
                round_id,
                session_id,
                tool_name,
                started_at,
            },
            Self::ToolCompletedInRound {
                tool_call_id,
                completion,
                ..
            } => MetricsMutation::ToolCompleted {
                tool_call_id,
                completion,
            },
        }
    }
}

impl MetricsMutation {
    pub(crate) async fn apply<S: MetricsStorage + ?Sized>(self, storage: &S) -> MetricsResult<()> {
        // Destructure the owned mutation and call its storage method in the
        // same field order. Only the leading string arguments are borrowed.
        macro_rules! dispatch {
            ($($kind:ident($(&$key:ident,)+ $($value:ident),+ $(,)?) => $write:ident),+ $(,)?) => {
                match self {
                    $(Self::$kind { $($key,)+ $($value),+ } => {
                        storage.$write($(&$key,)+ $($value),+).await
                    },)+
                    Self::ModelCallPrefixCache(usage) => storage.record_model_call_prefix_cache(usage).await,
                }
            };
        }

        dispatch! {
            SessionStarted(&session_id, &model, started_at) => upsert_session_start,
            SessionMessageCount(&session_id, message_count, updated_at) => update_session_message_count,
            SessionCompleted(&session_id, status, completed_at) => complete_session,
            RoundStarted(&round_id, &session_id, &model, started_at) => insert_round_start,
            RoundCompleted(
                &round_id, completed_at, status, usage, prompt_cached_tool_outputs,
                prompt_cached_tool_tokens_saved, error,
            ) => complete_round,
            ToolDecision(&round_id, &tool_call_id, decision) => record_tool_decision,
            ToolStarted(&tool_call_id, &round_id, &session_id, &tool_name, started_at) => insert_tool_start,
            ToolCompleted(&tool_call_id, completion) => complete_tool_call,
            ExecuteSyncMismatch(&reason, occurred_at) => increment_execute_sync_mismatch,
            ForwardStarted(&forward_id, &endpoint, &model, is_stream, started_at) => insert_forward_start,
            ForwardCompleted(
                &forward_id, completed_at, status_code, status, usage, token_details, error,
            ) => complete_forward,
        }
    }
}
