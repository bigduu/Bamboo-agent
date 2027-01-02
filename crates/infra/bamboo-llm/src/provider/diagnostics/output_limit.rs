use super::{current_completion_diagnostics, CompletionDiagnostics, Mode};
use crate::provider::{LLMError, LLMProvider, Result};
use crate::providers::common::request_overrides::{ENDPOINT_CHAT_COMPLETIONS, ENDPOINT_RESPONSES};
use bamboo_domain::ReasoningEffort;

pub const OUTPUT_LIMIT_CONVERGENCE_HINT: &str =
    "Bamboo runtime recovery: use the work already completed. Keep this step small. \
     If you can answer now, give the concise answer. If more work is needed, make only the \
     single next useful tool call. Otherwise, report confirmed progress and what remains.";

pub const OUTPUT_LIMIT_TRUNCATED_TOOL_HINT: &str =
    "Bamboo discarded an incomplete tool call before execution. Use the results already \
     available and do not repeat completed actions. If more work is needed, make one \
     smaller, complete tool call. Split long writes into separate steps. Otherwise \
     answer concisely from the available evidence.";

/// An attempt authorized by a completed request's wire controls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputLimitRecovery {
    controls: OutputLimitRecoveryControls,
    step: OutputLimitStep,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputLimitStep {
    RetryTruncatedClientTool,
    Converge,
    Split,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutputLimitRecoveryControls {
    pub(crate) endpoint: &'static str,
    pub(crate) effort: Option<ReasoningEffort>,
    pub(crate) output_limit: Option<u64>,
    pub(crate) compatible_messages: bool,
}

impl OutputLimitRecovery {
    pub fn is_convergence(self) -> bool {
        self.step == OutputLimitStep::Converge
    }

    pub fn is_truncated_client_tool_retry(self) -> bool {
        self.step == OutputLimitStep::RetryTruncatedClientTool
    }

    /// Only the recovery request gets this instruction. Task splits supply
    /// their own stage-specific instructions.
    pub fn advisory(self) -> Option<&'static str> {
        match self.step {
            OutputLimitStep::Converge => Some(OUTPUT_LIMIT_CONVERGENCE_HINT),
            OutputLimitStep::RetryTruncatedClientTool => Some(OUTPUT_LIMIT_TRUNCATED_TOOL_HINT),
            OutputLimitStep::Split => None,
        }
    }

    pub fn output_limit(self) -> Option<u64> {
        self.controls.output_limit
    }

    pub fn tighten_output_limit(mut self, limit: u32) -> Self {
        self.controls.output_limit = self
            .controls
            .output_limit
            .map(|cap| cap.min(u64::from(limit)));
        self
    }

    pub fn allows_task_split(self) -> bool {
        self.is_convergence()
    }

    pub fn prefers_task_split(self) -> bool {
        self.controls.compatible_messages && self.allows_task_split()
    }

    pub fn for_task_split(self) -> Self {
        Self {
            step: OutputLimitStep::Split,
            ..self
        }
    }
}

const MISSING_MESSAGES_OUTPUT_LIMIT: &str = "Messages requires max_tokens. Configure max_output_tokens for the selected model or use a route that reports it.";

impl LLMError {
    /// Identify the local Messages limit check while preserving the terminal
    /// request failure contract for callers of the provider.
    pub fn is_missing_messages_output_limit(&self) -> bool {
        matches!(self, Self::RequestFailed(reason) if reason == MISSING_MESSAGES_OUTPUT_LIMIT)
    }
}

// Messages has no wire representation for "use the provider default".
// Keep this per-request allowance out of model metadata and Work accounting.
const MESSAGES_CHAT_DEFAULT_TOKENS: u32 = 65_536;

/// Resolve the required Messages field and fit it to the known window.
pub(crate) async fn required_messages_output_limit(
    provider: &dyn LLMProvider,
    model: &str,
    explicit: Option<u32>,
) -> Result<u32> {
    let diagnostics = current_completion_diagnostics();
    let window = diagnostics
        .as_ref()
        .and_then(CompletionDiagnostics::model_window_limit);
    let reported = if explicit.is_none() && !crate::retry::work_request_budget_active() {
        provider
            .model_info_for_request(model)
            .await
            .ok()
            .flatten()
            .and_then(|info| info.max_output_tokens)
    } else {
        None
    };
    let output_limit = explicit
        .or(reported)
        .or_else(|| {
            diagnostics
                .is_some_and(|d| d.allows_provider_default_output())
                .then_some(MESSAGES_CHAT_DEFAULT_TOKENS)
        })
        .ok_or_else(|| LLMError::RequestFailed(MISSING_MESSAGES_OUTPUT_LIMIT.into()))?;
    Ok(window.map_or(output_limit, |room| output_limit.min(room)))
}

/// Whether the protocol explicitly reported exhaustion of the output allowance.
/// A token count alone cannot distinguish a complete reply from a partial one.
pub fn is_output_token_limit(finish_reason: &str) -> bool {
    matches!(
        finish_reason,
        "max_tokens" | "length" | "MAX_TOKENS" | "max_output_tokens"
    )
}

impl CompletionDiagnostics {
    fn requested_recovery(&self) -> Option<OutputLimitRecovery> {
        match self.mode {
            Mode::AgentRound { recovery, .. } => recovery,
            _ => None,
        }
    }

    pub(crate) fn is_output_limit_recovery(&self) -> bool {
        self.requested_recovery().is_some()
    }

    pub(crate) fn is_task_split(&self) -> bool {
        self.requested_recovery()
            .is_some_and(|retry| retry.step == OutputLimitStep::Split)
    }

    /// A recovery step needs a confirmed successful protocol boundary.
    pub fn has_recovery_completion(&self) -> bool {
        use crate::providers::common::request_overrides::{
            ENDPOINT_MESSAGES, ENDPOINT_STREAM_GENERATE_CONTENT,
        };
        let state = self.state();
        !state.provider_tool_seen
            && match (state.endpoint, state.finish_reason) {
                (Some(ENDPOINT_MESSAGES), Some("end_turn" | "tool_use" | "stop_sequence")) => {
                    state.messages_stopped
                }
                (
                    Some(ENDPOINT_CHAT_COMPLETIONS),
                    Some("stop" | "tool_calls" | "function_call"),
                )
                | (Some(ENDPOINT_RESPONSES), Some("completed"))
                | (Some(ENDPOINT_STREAM_GENERATE_CONTENT), Some("STOP")) => true,
                _ => false,
            }
    }

    pub fn output_limit(&self) -> Option<u64> {
        self.state().output_limit
    }

    pub fn output_limit_recovery(&self) -> Option<OutputLimitRecovery> {
        if self.is_output_limit_recovery() {
            return None;
        }
        Some(OutputLimitRecovery {
            controls: self.state().recovery_controls?,
            step: OutputLimitStep::Converge,
        })
    }

    /// Responses-only entry point for callers that already verified JSON EOF.
    pub fn truncated_responses_client_tool_retry(&self) -> Option<OutputLimitRecovery> {
        self.client_tool_retry_candidate(None)
    }

    /// Authorize one fresh request at the original effort before dispatch. A token
    /// limit by itself does not establish that a function was cut short.
    pub fn truncated_client_tool_retry(
        &self,
        calls: &[bamboo_domain::ToolCall],
    ) -> Option<OutputLimitRecovery> {
        let retry = self.client_tool_retry_candidate(match calls {
            [call] => Some(call),
            _ => None,
        })?;
        calls
            .iter()
            .any(|call| {
                serde_json::from_str::<serde_json::Value>(&call.function.arguments)
                    .is_err_and(|error| error.is_eof())
            })
            .then_some(retry)
    }

    fn client_tool_retry_candidate(
        &self,
        single_chat_call: Option<&bamboo_domain::ToolCall>,
    ) -> Option<OutputLimitRecovery> {
        let state = self.state();
        let controls = state.recovery_controls?;
        if state.provider_tool_seen {
            return None;
        }
        match (state.endpoint?, state.finish_reason?) {
            (ENDPOINT_RESPONSES, "max_output_tokens")
                if state.responses_incomplete_with_client_items_only => {}
            (ENDPOINT_CHAT_COMPLETIONS, "length") if state.replay.private_chat_tool() => {
                // Chat has no terminal output snapshot. Require a single
                // unfinished object as well as private raw function deltas.
                let call = single_chat_call?;
                if call.tool_type != "function"
                    || !call.function.arguments.trim_start().starts_with('{')
                {
                    return None;
                }
            }
            _ => return None,
        }
        Some(OutputLimitRecovery {
            step: OutputLimitStep::RetryTruncatedClientTool,
            controls,
        })
    }

    pub(crate) fn observe_agent_round_request(
        &self,
        endpoint: &'static str,
        output_limit: Option<u64>,
        wire_effort: Option<ReasoningEffort>,
        candidate: Option<OutputLimitRecoveryControls>,
        private_request: bool,
    ) -> Result<()> {
        let mut state = self.state();
        let requested = self.requested_recovery();
        if requested.is_some() && state.endpoint.is_some() {
            return Err(LLMError::RequestFailed(
                "output-limit recovery permits one provider send per request".into(),
            ));
        }
        state.output_limit = output_limit;
        if !private_request {
            state.replay.block("request_shape");
        }
        state.changed_protocol |= state.endpoint.is_some_and(|previous| previous != endpoint);
        state.endpoint = Some(endpoint);
        // Trace the request even if its prompt precludes a recovery hint.
        if let Some(trace) = &mut state.attribution {
            trace.effort = wire_effort;
        }
        if let Some(expected) = requested {
            let lost_private_chat = expected.is_truncated_client_tool_retry()
                && endpoint == ENDPOINT_CHAT_COMPLETIONS
                && !private_request;
            if candidate != Some(expected.controls) || state.changed_protocol || lost_private_chat {
                return Err(LLMError::RequestFailed(
                    "Output-limit recovery no longer matches the original request controls".into(),
                ));
            }
        }
        // A first attempt or a reasoning-only retry may end midway through
        // a tool call. A replacement tool call and a split are already bounded.
        state.recovery_controls = candidate.filter(|_| {
            !state.changed_protocol && requested.is_none_or(OutputLimitRecovery::is_convergence)
        });
        Ok(())
    }
}
