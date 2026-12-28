//! Each logical model call may refit its request more than once. Only its
//! last, checkpointed draft reaches the provider and earns a usage receipt.
use super::*;
use crate::runtime::runner::{
    self, desktop, round_lifecycle as lifecycle, streamed_reads::StreamReads,
};
use crate::runtime::stream::handler::{
    StreamHandlingFailure, StreamHandlingOutput, StreamTimeoutContext,
};
use bamboo_infrastructure::telemetry::Observation;
use lifecycle::{
    context_preparation::PreparedRoundContext, token_budget::RoundOutputPlan, AcceptanceStage,
};

mod bootstrap;
mod consume;
mod fit;
mod publication;
use publication::Replies;
mod usage;

type Outcome = Result<(StreamExecutionOutput, RequestRetryLog), AgentError>;
type LaunchResult = (desktop::Launch, Result<serde_json::Value, AgentError>);

struct Call<'a> {
    config: &'a AgentLoopConfig,
    llm: &'a Arc<dyn LLMProvider>,
    frame: &'a LlmStreamFrame<'a>,
    round: &'a RoundPreparation,
    base_tool_schemas: &'a [ToolSchema],
    policy: RoundRecoveryPolicy<'a>,
    resume: Option<&'a lifecycle::DisconnectRetry>,
    continuation_enabled: bool,
    responses_policy: ResponsesRequestOptions,
    started: std::time::Instant,
}

/// The exact inputs chosen by the final fit. The original catalog remains
/// available to tool dispatch even when the provider receives a projection.
struct Fitted<'a> {
    budget: TokenBudget,
    prepared_context: PreparedContext,
    prepared_envelope: PreparedRequestEnvelope,
    previous_response_id: Option<String>,
    final_usage: ProjectedRequestUsage,
    output_plan: RoundOutputPlan,
    required_tool: Option<&'static str>,
    tool_dispatch: RoundToolDispatch,
    projected_schemas: Option<Vec<ToolSchema>>,
    observation_checkpoint: Option<&'a dyn RuntimeSessionPersistence>,
}

struct Accounting<'a> {
    // Drop the usage fallback before leaving the observation span.
    guard: ModelUsageGuard<'a>,
    observation: Observation,
    journal: Journal,
    model_started: Option<std::time::Instant>,
}

struct Journal {
    journal_enabled: bool,
    frame_snapshot: Option<Arc<bamboo_domain::prompt_frame::PromptFrame>>,
}

/// A successful HTTP bootstrap. Retain the observer and the same diagnostics
/// through stream decoding, interrupted-output handling and final accounting.
struct Accepted<'a> {
    stream: bamboo_llm::LLMStream,
    provider_manages_retry_budget: bool,
    launch: Option<LaunchResult>,
    desktop: Option<&'a dyn desktop::EarlyDispatch>,
    reads: Option<Box<StreamReads<'a>>>,
    timeout: StreamTimeoutContext,
    replies: Replies,
    completion: CompletionDiagnostics,
    retry_log: RequestRetryLog,
    accounting: Accounting<'a>,
}

#[allow(clippy::too_many_arguments)]
pub(in crate::runtime::runner::round_lifecycle) async fn execute_llm_stream_with_summary_deadline(
    session: &mut Session,
    config: &AgentLoopConfig,
    llm: &Arc<dyn LLMProvider>,
    prepared_context: PreparedContext,
    evidence: Option<lifecycle::context_preparation::EvidenceCandidate>,
    tool_schemas: &[ToolSchema],
    frame: &LlmStreamFrame<'_>,
    round: &RoundPreparation,
) -> Result<(StreamExecutionOutput, RequestRetryLog), AgentError> {
    let budget = frame.budget.clone();
    let started = std::time::Instant::now();
    let policy = frame.output_limit_recovery.unwrap_or_default();
    let resume = policy.disconnect.and_then(|receipt| receipt.get());
    // Stateful chaining is gated on the request policy: a `store=false` turn is
    // never persisted upstream, so its id must not be sent back (it would 400
    // with `previous_response_not_found`) nor kept in session metadata.
    let responses_policy = engine_responses_policy();
    let continuation_enabled = bamboo_domain::ChildContextBinding::from_session(session)
        .map_err(|error| AgentError::Budget(error.to_string()))?
        .is_none()
        && policy.task_split.is_none()
        && !policy.tools_disabled()
        && responses_continuation_enabled(&responses_policy, frame.provider_type);

    let call = Call {
        config,
        llm,
        frame,
        round,
        base_tool_schemas: tool_schemas,
        policy,
        resume,
        continuation_enabled,
        responses_policy,
        started,
    };
    call.fit(
        session,
        PreparedRoundContext {
            budget,
            prepared_context,
            evidence,
        },
    )
    .await
}

struct Decoded<'a> {
    output: StreamHandlingOutput,
    reads: Option<Box<StreamReads<'a>>>,
    completion: CompletionDiagnostics,
    retry_log: RequestRetryLog,
    accounting: Accounting<'a>,
}
