use super::{current_completion_diagnostics, CompletionDiagnostics, Mode};
use crate::provider::{LLMError, LLMProvider, Result};
use bamboo_domain::ReasoningEffort;

pub const OUTPUT_LIMIT_CONVERGENCE_HINT: &str =
    "Bamboo runtime recovery: use the work already completed. Keep this step small. \
     If you can answer now, give the concise answer. If more work is needed, make only the \
     single next useful tool call. Otherwise, report confirmed progress and what remains.";

/// An attempt authorized by a completed request's wire controls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputLimitRecovery {
    controls: OutputLimitRecoveryControls,
    step: OutputLimitStep,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputLimitStep {
    LowerEffort,
    RetryTruncatedClientTool,
    Converge,
    Split { lower_effort: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutputLimitRecoveryControls {
    pub(crate) endpoint: &'static str,
    pub(crate) lowerable_effort: Option<ReasoningEffort>,
    pub(crate) output_limit: Option<u64>,
    pub(crate) allows_convergence: bool,
    pub(crate) compatible_messages: bool,
}

impl OutputLimitRecovery {
    pub fn is_convergence(self) -> bool {
        self.step == OutputLimitStep::Converge
    }

    pub fn is_truncated_client_tool_retry(self) -> bool {
        self.step == OutputLimitStep::RetryTruncatedClientTool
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
        self.controls.allows_convergence
    }

    pub fn prefers_task_split(self) -> bool {
        self.controls.compatible_messages && self.allows_task_split()
    }

    pub fn for_task_split(self) -> Self {
        Self {
            step: OutputLimitStep::Split {
                lower_effort: self.is_convergence() && !self.controls.compatible_messages,
            },
            ..self
        }
    }

    fn lowers_effort(self) -> bool {
        self.controls
            .lowerable_effort
            .is_some_and(|effort| effort != ReasoningEffort::Low)
            && !matches!(
                self.step,
                OutputLimitStep::Split {
                    lower_effort: false
                }
            )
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
            .is_some_and(|retry| matches!(retry.step, OutputLimitStep::Split { .. }))
    }

    /// A recovery step needs a confirmed successful protocol boundary.
    pub fn has_recovery_completion(&self) -> bool {
        use crate::providers::common::request_overrides::{
            ENDPOINT_CHAT_COMPLETIONS, ENDPOINT_MESSAGES, ENDPOINT_RESPONSES,
            ENDPOINT_STREAM_GENERATE_CONTENT,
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
        self.state().next_recovery
    }

    /// Authorize one lower-effort retry of an incomplete Responses client tool
    /// call. The caller confirms that the tool arguments were truncated.
    pub fn truncated_responses_client_tool_retry(&self) -> Option<OutputLimitRecovery> {
        use crate::providers::common::request_overrides::ENDPOINT_RESPONSES;

        let state = self.state();
        state
            .next_recovery
            .filter(|retry| {
                retry.step == OutputLimitStep::LowerEffort
                    && state.endpoint == Some(ENDPOINT_RESPONSES)
                    && state.finish_reason == Some("max_output_tokens")
                    && state.responses_incomplete_with_client_items_only
                    && !state.provider_tool_seen
            })
            .map(|retry| OutputLimitRecovery {
                step: OutputLimitStep::RetryTruncatedClientTool,
                ..retry
            })
    }

    pub(crate) fn observe_agent_round_request(
        &self,
        endpoint: &'static str,
        output_limit: Option<u64>,
        candidate: Option<OutputLimitRecoveryControls>,
        private_request: bool,
    ) -> Result<bool> {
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
        // Only report an effort backed by the actual request controls.
        if let Some(trace) = &mut state.attribution {
            trace.effort = candidate.and_then(|controls| controls.lowerable_effort);
        }
        if let Some(expected) = requested {
            if candidate != Some(expected.controls) || state.changed_protocol {
                return Err(LLMError::RequestFailed(
                    "Output-limit recovery no longer matches the original request controls".into(),
                ));
            }
            state.next_recovery = (expected.step == OutputLimitStep::LowerEffort
                && expected.controls.allows_convergence)
                .then_some(OutputLimitRecovery {
                    step: OutputLimitStep::Converge,
                    ..expected
                });
            if expected.lowers_effort() {
                if let Some(trace) = &mut state.attribution {
                    trace.effort = Some(ReasoningEffort::Low);
                }
            }
            return Ok(expected.lowers_effort());
        }
        if !state.changed_protocol {
            state.next_recovery = candidate.and_then(|controls| {
                let step = if controls
                    .lowerable_effort
                    .is_none_or(|effort| effort == ReasoningEffort::Low)
                {
                    OutputLimitStep::Converge
                } else {
                    OutputLimitStep::LowerEffort
                };
                (step != OutputLimitStep::Converge || controls.allows_convergence)
                    .then_some(OutputLimitRecovery { controls, step })
            });
        } else {
            state.next_recovery = None;
        }
        Ok(false)
    }
}
