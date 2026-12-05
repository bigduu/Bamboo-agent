use bamboo_domain::reasoning::ReasoningEffort;
use bamboo_domain::ProviderModelRef;
use serde::{Deserialize, Serialize};

/// Stable reasons explaining why the frontend must resynchronize before execute.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExecuteSyncReason {
    MessageCountMismatch,
    LastMessageIdMismatch,
    PendingQuestionMismatch,
}

impl ExecuteSyncReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MessageCountMismatch => "message_count_mismatch",
            Self::LastMessageIdMismatch => "last_message_id_mismatch",
            Self::PendingQuestionMismatch => "pending_question_mismatch",
        }
    }
}

/// Client waterline used to detect stale frontend state before execution starts.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExecuteClientSync {
    /// Number of messages the client last confirmed from the server.
    pub client_message_count: usize,
    /// Last confirmed backend message id known by the client.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_last_message_id: Option<String>,
    /// Whether the client currently believes the session is waiting for a question response.
    #[serde(default)]
    pub client_has_pending_question: bool,
    /// Tool call id for the currently pending question, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_pending_question_tool_call_id: Option<String>,
}

/// Server snapshot describing whether the frontend must reload state before execute.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExecuteSyncInfo {
    /// Whether the client must resynchronize before a new execution can start.
    pub need_sync: bool,
    /// Specific mismatch reason when `need_sync == true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<ExecuteSyncReason>,
    /// Current number of persisted messages on the server.
    pub server_message_count: usize,
    /// Current last persisted message id on the server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_last_message_id: Option<String>,
    /// Whether the server is waiting for a pending conclusion_with_options-style response.
    pub has_pending_question: bool,
    /// Tool call id for the pending question on the server, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_question_tool_call_id: Option<String>,
    /// Whether the server sees resumable pending user work for execute.
    pub has_pending_user_message: bool,
}

/// Response returned after triggering agent execution.
///
/// # Fields
///
/// * `session_id` - The session identifier
/// * `status` - Execution status ("started", "already_running", "queued", "completed")
/// * `events_url` - URL endpoint to subscribe to agent events (SSE)
/// * `run_id` - Unique identifier for this execution run (present when started/already_running)
#[derive(Serialize, Deserialize)]
pub struct ExecuteResponse {
    /// Session identifier for tracking this execution
    pub session_id: String,
    /// Current execution status
    pub status: String,
    /// SSE endpoint URL for receiving real-time events
    pub events_url: String,
    /// Optional sync snapshot allowing the frontend to reconcile with server state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync: Option<ExecuteSyncInfo>,
    /// Unique run identifier for correlating SSE events across reconnects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
}

/// Request payload for agent execution.
///
/// # Fields
///
/// * `model` - Optional model identifier used only as a compatibility fallback
///
/// # Note
///
/// The `model` parameter is optional.
///
/// Runtime behavior is session-driven:
/// - prefer `session.model`
/// - then provider default model
/// - finally `request.model` as a compatibility fallback
///
/// # Examples
///
/// ```json
/// {
///   "model": "claude-3-opus"
/// }
/// ```
#[derive(Default, Serialize, Deserialize)]
pub struct ExecuteRequest {
    /// Optional model compatibility fallback for execution.
    #[serde(default)]
    pub model: Option<String>,
    /// Optional provider name (used with provider_model_ref feature).
    #[serde(default)]
    pub provider: Option<String>,
    /// Optional provider+model reference (takes priority when present).
    #[serde(default)]
    pub model_ref: Option<ProviderModelRef>,
    /// Optional per-execution skill mode override (for example: "code", "ask").
    ///
    /// When provided, skill discovery prefers `skills-<mode>` directories.
    #[serde(default)]
    pub skill_mode: Option<String>,
    /// Optional reasoning effort override for this execution.
    ///
    /// When omitted, the active provider default from config is used.
    #[serde(default)]
    pub reasoning_effort: Option<ReasoningEffort>,
    /// Optional server-confirmed client cursor used for pre-execution sync checks.
    #[serde(default)]
    pub client_sync: Option<ExecuteClientSync>,
    /// Whether this run has NO interactive human approver (headless `-p`, a
    /// scheduled job, a deployed broker). #74: this is re-derived per
    /// user-initiated execute and OVERWRITES the session's persisted
    /// `no_human_approver`, so a session first run headlessly and later reopened
    /// interactively (UI omits this → `false`) correctly resets to the
    /// human-present posture. Suspend/resume does NOT go through this handler,
    /// so a within-run resume keeps the persisted posture.
    #[serde(default)]
    pub no_human_approver: bool,
    /// Optional per-run resource guardrail override (issue #221): token /
    /// tool-call / subagent budget for THIS execution. TIGHTEN-ONLY: per
    /// field, the effective limit is the minimum of this override and the
    /// config-level `run_budget` default — a client can lower the operator's
    /// ceiling for one run but can never raise or remove it (a looser value
    /// is silently clamped to the config default). An unset field keeps the
    /// config default, which may itself be unlimited.
    #[serde(default)]
    pub run_budget: Option<bamboo_config::RunBudgetConfig>,
    /// Explicit initial upstream HTTP retry option for THIS execute only.
    /// Omission keeps finite automatic retries; Stop cancels continuous retries.
    #[serde(default)]
    pub upstream_retry: Option<bamboo_llm::retry::UpstreamRetry>,
    /// Opt into a nonterminal live bootstrap offer for this interactive Root.
    /// Omission keeps the existing finite failure behavior.
    #[serde(default)]
    pub live_bootstrap_resume: bool,
    /// Resume the previous interrupted run from its saved context.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub resume_interrupted: bool,
}

impl ExecuteRequest {
    pub(crate) fn allows_local_chat(&self, input: &super::super::chat::ChatRequest) -> bool {
        self.skill_mode.is_none()
            && self.client_sync.is_none()
            && !self.no_human_approver
            && self.run_budget.is_none()
            && self.upstream_retry.is_none()
            // Live bootstrap offers apply only when negotiation selects the Actor.
            && !self.resume_interrupted
            && self
                .model
                .as_ref()
                .is_none_or(|v| input.model.as_ref() == Some(v))
            && self
                .provider
                .as_ref()
                .is_none_or(|v| input.provider.as_ref() == Some(v))
            && self
                .model_ref
                .as_ref()
                .is_none_or(|v| input.model_ref.as_ref() == Some(v))
            && self
                .reasoning_effort
                .is_none_or(|v| input.reasoning_effort == Some(v))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_execute_response_serialization() {
        let response = ExecuteResponse {
            session_id: "session-123".to_string(),
            status: "started".to_string(),
            events_url: "/api/v1/execute/session-123/events".to_string(),
            sync: None,
            run_id: Some("run-456".to_string()),
        };

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("session-123"));
        assert!(json.contains("started"));
        assert!(json.contains("events"));
        assert!(json.contains("run-456"));
    }

    #[test]
    fn test_execute_response_completed() {
        let response = ExecuteResponse {
            session_id: "sess-456".to_string(),
            status: "completed".to_string(),
            events_url: "/events/sess-456".to_string(),
            sync: Some(ExecuteSyncInfo {
                need_sync: false,
                reason: None,
                server_message_count: 3,
                server_last_message_id: Some("msg-3".to_string()),
                has_pending_question: false,
                pending_question_tool_call_id: None,
                has_pending_user_message: false,
            }),
            run_id: None,
        };

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("completed"));
        assert!(json.contains("server_message_count"));
        // run_id should be absent when None (skip_serializing_if)
        assert!(!json.contains("run_id"));
    }

    #[test]
    fn test_execute_request_deserialization() {
        let json = r#"{"model":"claude-3-opus"}"#;
        let req: ExecuteRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.model.as_deref(), Some("claude-3-opus"));
        assert!(req.skill_mode.is_none());
        assert!(req.reasoning_effort.is_none());
        assert!(req.client_sync.is_none());
        assert!(
            req.run_budget.is_none(),
            "omitted run_budget means \"use the config default\", not \"unlimited\""
        );
    }

    /// Issue #221 plumb-through: a client can set a per-run token/tool-call/
    /// subagent budget override on the `POST /execute` body, and it decodes
    /// into the same `bamboo_config::RunBudgetConfig` the config-level default
    /// uses — no separate wire DTO to keep in sync.
    #[test]
    fn upstream_retry_is_explicit_and_rejects_unknown_modes() {
        let ordinary: ExecuteRequest = serde_json::from_str("{}").unwrap();
        assert!(ordinary.upstream_retry.is_none());
        let continuous: ExecuteRequest =
            serde_json::from_str(r#"{"upstream_retry":{"mode":"until_cancelled"}}"#).unwrap();
        assert_eq!(
            continuous.upstream_retry,
            Some(bamboo_llm::retry::UpstreamRetry::UntilCancelled)
        );
        assert!(
            serde_json::from_str::<ExecuteRequest>(r#"{"upstream_retry":{"mode":"unknown"}}"#)
                .is_err()
        );
    }

    #[test]
    fn test_execute_request_deserializes_run_budget_override() {
        let json = r#"{
            "model": "claude-3-opus",
            "run_budget": { "max_total_tokens": 50000, "max_subagents": 2 }
        }"#;
        let req: ExecuteRequest = serde_json::from_str(json).unwrap();

        let run_budget = req.run_budget.expect("run_budget should deserialize");
        assert_eq!(run_budget.max_total_tokens, Some(50_000));
        assert_eq!(
            run_budget.max_tool_calls, None,
            "an omitted field within run_budget falls back to the config default, not zero"
        );
        assert_eq!(run_budget.max_subagents, Some(2));
    }

    #[test]
    fn test_execute_request_with_reasoning_effort() {
        let json = r#"{"model":"claude-3-opus","reasoning_effort":"high"}"#;
        let req: ExecuteRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.model.as_deref(), Some("claude-3-opus"));
        assert!(req.skill_mode.is_none());
        assert!(req.reasoning_effort.is_some());
        assert!(req.client_sync.is_none());
    }

    #[test]
    fn test_execute_request_with_skill_mode() {
        let json = r#"{"model":"claude-3-opus","skill_mode":"code"}"#;
        let req: ExecuteRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.model.as_deref(), Some("claude-3-opus"));
        assert_eq!(req.skill_mode.as_deref(), Some("code"));
    }

    #[test]
    fn test_execute_request_with_client_sync() {
        let json = r#"{
            "model":"claude-3-opus",
            "client_sync":{
                "client_message_count":12,
                "client_last_message_id":"msg-12",
                "client_has_pending_question":true,
                "client_pending_question_tool_call_id":"toolu_123"
            }
        }"#;
        let req: ExecuteRequest = serde_json::from_str(json).unwrap();

        let client_sync = req.client_sync.expect("client sync should deserialize");
        assert_eq!(client_sync.client_message_count, 12);
        assert_eq!(
            client_sync.client_last_message_id.as_deref(),
            Some("msg-12")
        );
        assert!(client_sync.client_has_pending_question);
        assert_eq!(
            client_sync.client_pending_question_tool_call_id.as_deref(),
            Some("toolu_123")
        );
    }

    #[test]
    fn test_execute_request_gpt4() {
        let json = r#"{"model":"gpt-4"}"#;
        let req: ExecuteRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.model.as_deref(), Some("gpt-4"));
    }

    #[test]
    fn test_execute_request_empty_model() {
        let json = r#"{"model":""}"#;
        let req: ExecuteRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.model.as_deref(), Some(""));
    }

    #[test]
    fn test_execute_request_special_characters_in_model() {
        let json = r#"{"model":"claude-3-opus-20240229"}"#;
        let req: ExecuteRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.model.as_deref(), Some("claude-3-opus-20240229"));
    }

    #[test]
    fn test_execute_sync_reason_serializes_as_stable_string() {
        let json = serde_json::to_string(&ExecuteSyncReason::PendingQuestionMismatch).unwrap();
        assert_eq!(json, "\"pending_question_mismatch\"");
    }
}
