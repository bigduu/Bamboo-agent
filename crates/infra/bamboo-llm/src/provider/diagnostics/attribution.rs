//! Correlate physical sends inside one logical model round. These fields
//! stay in local tracing and never become part of the provider request.

use super::CompletionDiagnostics;
use bamboo_domain::ReasoningEffort;
use std::future::Future;
use uuid::Uuid;

#[derive(Clone, Copy, Debug)]
pub enum RequestStage {
    Initial,
    TurnRetry,
    StreamResume,
    ContextOverflow,
    LowerEffort,
    TruncatedTool,
    Convergence,
    SplitPlan { repeated_reasoning: bool },
    SplitCorrection,
    SplitWork,
    SplitReport,
}

impl RequestStage {
    fn labels(self) -> (&'static str, &'static str) {
        match self {
            Self::Initial => ("initial", "none"),
            Self::TurnRetry => ("turn_retry", "turn_error"),
            Self::StreamResume => ("stream_resume", "stream_disconnect"),
            Self::ContextOverflow => ("context_recovery", "context_overflow"),
            Self::LowerEffort => ("lower_effort", "output_limit"),
            Self::TruncatedTool => ("retry_tool", "truncated_tool"),
            Self::Convergence => ("convergence", "output_limit"),
            Self::SplitPlan { repeated_reasoning } => (
                "split_plan",
                if repeated_reasoning {
                    "reasoning_repetition"
                } else {
                    "output_limit"
                },
            ),
            Self::SplitCorrection => ("split_correction", "invalid_plan"),
            Self::SplitWork => ("split_work", "task_split"),
            Self::SplitReport => ("split_report", "task_split"),
        }
    }
}

tokio::task_local! {
    static ROUND: (Uuid, RequestStage);
}

impl RequestStage {
    /// Only an agent completion constructed inside this future inherits the
    /// round. Other model requests on the same session remain independent.
    pub async fn scope<F: Future>(self, logical_request_id: Uuid, future: F) -> F::Output {
        ROUND.scope((logical_request_id, self), future).await
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Attribution {
    logical_request_id: Uuid,
    provider_call_id: Uuid,
    stage: RequestStage,
    attempt: u32,
    reported_tier: bool,
    pub(super) effort: Option<ReasoningEffort>,
}

impl Attribution {
    pub(super) fn current() -> Option<Self> {
        ROUND
            .try_with(|&(logical_request_id, stage)| Self {
                logical_request_id,
                provider_call_id: Uuid::new_v4(),
                stage,
                attempt: 0,
                reported_tier: false,
                effort: None,
            })
            .ok()
    }

    pub(super) fn start(&mut self) -> Self {
        self.attempt = self.attempt.saturating_add(1);
        self.reported_tier = false;
        *self
    }

    pub(super) fn record(self) {
        let (recovery_stage, recovery_reason) = self.stage.labels();
        tracing::info!(
            target: "bamboo_llm::request",
            logical_request_id = %self.logical_request_id,
            provider_call_id = %self.provider_call_id,
            attempt = self.attempt,
            recovery_stage,
            recovery_reason,
            reasoning_effort = self.effort.map_or("unknown", ReasoningEffort::as_str),
            "LLM request attempt"
        );
    }
}

impl CompletionDiagnostics {
    pub(super) fn record_service_tier(&self, event: &str, value: &serde_json::Value) {
        // Use only provider-reported service, independently of Bamboo's
        // reasoning effort. A request preference is not execution evidence.
        let raw = match event {
            "response.completed" | "response.incomplete" => value.pointer("/response/service_tier"),
            "message_start" => value.pointer("/message/usage/service_tier"),
            _ if value.get("choices").is_some() && value.get("service_tier").is_some() => {
                value.get("service_tier")
            }
            _ if value
                .pointer("/choices/0/finish_reason")
                .is_some_and(|v| v.is_string()) =>
            {
                None
            }
            _ => return,
        };
        const TIERS: &[&str] = &["default", "standard", "priority", "flex", "scale", "batch"];
        let service_tier = raw
            .and_then(serde_json::Value::as_str)
            .filter(|tier| TIERS.contains(tier))
            .unwrap_or("unknown");
        let t = {
            let mut state = self.state();
            let Some(trace) = &mut state.attribution else {
                return;
            };
            if trace.reported_tier {
                return;
            }
            trace.reported_tier = true;
            *trace
        };
        tracing::info!(
            target: "bamboo_llm::request",
            logical_request_id = %t.logical_request_id,
            provider_call_id = %t.provider_call_id,
            attempt = t.attempt,
            service_tier,
            "LLM reported service tier"
        );
    }

    pub(crate) fn record_retry(&self, status: Option<u16>, headers_timeout_ms: Option<u64>) {
        let trace = self.state().attribution;
        if let Some(t) = trace {
            let retry_trigger = match (status, headers_timeout_ms) {
                (Some(_), _) => "http_status",
                (_, Some(_)) => "headers_timeout",
                _ => "transport",
            };
            tracing::info!(
                target: "bamboo_llm::request",
                logical_request_id = %t.logical_request_id,
                provider_call_id = %t.provider_call_id,
                attempt = t.attempt,
                retry_trigger,
                status,
                attempt_timeout_ms = headers_timeout_ms,
                "LLM retry_scheduled"
            );
        }
    }
}
