//! Decide whether an interrupted request may be replaced. The caller owns
//! the attempt receipt, telemetry and any transcript changes.
use std::sync::OnceLock;

use super::super::{canonical_token_usage, DisconnectRetry};
use crate::runtime::stream::handler::{InterruptedStreamOutput, ProviderUsageSnapshot};
use crate::runtime::token_estimation::estimate_completion_tokens;
use bamboo_agent_core::AgentError;
use bamboo_compression::{TiktokenTokenCounter, TokenCounter};
use bamboo_llm::provider::CompletionDiagnostics;
use bamboo_llm::retry::InitialHttpRetryObserver;
use tokio_util::sync::CancellationToken;

pub(super) struct InterruptedRequest<'a> {
    pub(super) partial: &'a InterruptedStreamOutput,
    pub(super) input_tokens: u32,
    pub(super) completion: &'a CompletionDiagnostics,
    pub(super) observer: &'a InitialHttpRetryObserver,
}

impl InterruptedRequest<'_> {
    /// A generic body error cannot authorize replay after any semantic delta.
    pub(super) fn classify(&self, error: AgentError, provider_managed: bool) -> AgentError {
        let partial = self.partial;
        let replay_unsafe = provider_managed
            || !partial.content.is_empty()
            || !partial.reasoning_content.is_empty()
            || !partial.partial_tool_calls.is_empty();
        match error {
            AgentError::LLM(message) if replay_unsafe => AgentError::LLMNonRetryable(message),
            AgentError::StreamTimeout(mut timeout) if partial.plain_text_only => {
                let usage = canonical_token_usage(
                    partial.provider_usage,
                    partial.input_tokens,
                    partial.output_tokens,
                    u64::from(self.input_tokens),
                    estimate_completion_tokens(&partial.content, &[]),
                );
                timeout.record_interrupted_attempt_tokens(
                    usage.prompt_tokens,
                    usage.completion_tokens,
                );
                AgentError::StreamTimeout(timeout)
            }
            other => other,
        }
    }

    /// Check scope, cancellation, wire evidence, connector authority and
    /// consumer evidence in order. Only the caller can publish the receipt.
    pub(super) fn prepare_retry<'a>(
        &self,
        receipt: Option<&'a OnceLock<DisconnectRetry>>,
        resuming: bool,
        cancel: &CancellationToken,
        usage: Option<ProviderUsageSnapshot>,
    ) -> Result<(&'a OnceLock<DisconnectRetry>, DisconnectRetry), &'static str> {
        let receipt = receipt.ok_or("scope")?;
        if resuming {
            return Err("replacement");
        }
        if cancel.is_cancelled() {
            return Err("cancelled");
        }
        if let Some(reason) = self.completion.private_stream_retry_block() {
            return Err(reason);
        }
        let permit = self.observer.check_stream_retry()?;
        let partial = self.partial;
        partial.private_stream_retry?;

        // A dropped stream may never send its usage trailer. Include
        // discarded arguments in the estimate without finalizing calls.
        let counter = TiktokenTokenCounter::default();
        let mut estimate = counter.count_text(&partial.reasoning_content);
        for call in &partial.partial_tool_calls {
            estimate = estimate
                .saturating_add(counter.count_text(&call.name))
                .saturating_add(counter.count_text(&call.arguments));
        }
        let usage = canonical_token_usage(
            self.completion.observed_provider_usage().or(usage),
            partial.input_tokens,
            partial.output_tokens,
            u64::from(self.input_tokens),
            u64::from(estimate),
        );
        Ok((receipt, DisconnectRetry { usage, permit }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::stream::handler::PartialToolCallSnapshot;

    #[test]
    fn replay_requires_no_semantic_output_and_an_unspent_scope() {
        let completion = CompletionDiagnostics::for_agent_round(None);
        let observer = InitialHttpRetryObserver::default();
        let receipt = OnceLock::new();
        let cancel = CancellationToken::new();
        cancel.cancel();
        for delta in ["", "text", "reasoning", "tool"] {
            let partial = InterruptedStreamOutput {
                visible_message: None,
                content: if delta == "text" { "visible" } else { "" }.into(),
                reasoning_content: if delta == "reasoning" { "partial" } else { "" }.into(),
                partial_tool_calls: if delta == "tool" {
                    vec![PartialToolCallSnapshot {
                        id: "call".into(),
                        tool_type: "function".into(),
                        name: "Read".into(),
                        arguments: "{".into(),
                        index: Some(0),
                    }]
                } else {
                    Vec::new()
                },
                plain_text_only: delta == "text",
                private_stream_retry: Ok(()),
                provider_usage: None,
                input_tokens: 0,
                output_tokens: 0,
            };
            let attempt = InterruptedRequest {
                partial: &partial,
                input_tokens: 3,
                completion: &completion,
                observer: &observer,
            };
            for managed in [false, true] {
                let error = attempt.classify(AgentError::LLM("interrupted".into()), managed);
                assert_eq!(
                    matches!(error, AgentError::LLMNonRetryable(_)),
                    managed || !delta.is_empty(),
                );
            }
            for (scope, resuming, denied) in [
                (None, true, "scope"),
                (Some(&receipt), true, "replacement"),
                (Some(&receipt), false, "cancelled"),
            ] {
                let result = attempt.prepare_retry(scope, resuming, &cancel, None);
                assert_eq!(result.err(), Some(denied));
                assert!(receipt.get().is_none());
            }
        }
    }
}
