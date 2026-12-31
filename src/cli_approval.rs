//! One-shot choices for the local and HTTP CLI clients. The Host remains
//! responsible for permission checks, expiry and committing the exact answer.
use bamboo_tools::permission::{PermissionDecision, PermissionDecisionKind as Choice};
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
pub(crate) struct Approval {
    session_id: String,
    request_id: String,
    request_generation: String,
    allowed_decisions: Vec<Choice>,
}

pub(crate) const UNAVAILABLE: &str =
    "Current permission request unavailable. Check the pending approval with its owner.";

impl Approval {
    /// Read the same pending display in both clients. Never infer permission
    /// from a question, a tool name or an option that happens to say Approve.
    pub(crate) fn pending(session: &str, view: &Value) -> Result<Option<Self>, &'static str> {
        if view["has_pending_question"] != true {
            return Err("No pending question to answer.");
        }
        match view["interaction_kind"].as_str() {
            Some("clarification") if view["permission_request"].is_null() => return Ok(None),
            Some("permission") => {}
            _ => return Err(UNAVAILABLE),
        }
        let request = Self::deserialize(&view["permission_request"]).map_err(|_| UNAVAILABLE)?;
        if request.session_id != session
            || request.request_id.trim().is_empty()
            || view["tool_call_id"] != request.request_id
            || request.request_generation.trim().is_empty()
        {
            return Err(UNAVAILABLE);
        }
        Ok(Some(request))
    }

    pub(crate) fn generation(&self) -> &str {
        &self.request_generation
    }

    pub(crate) fn choices(&self) -> Vec<String> {
        ["Approve", "Deny"]
            .into_iter()
            .filter(|choice| self.decision(choice).is_ok())
            .map(String::from)
            .collect()
    }

    pub(crate) fn decision(&self, answer: &str) -> Result<PermissionDecision, &'static str> {
        let decision = match answer.trim().to_ascii_lowercase().as_str() {
            "approve" | "allow_once" => Choice::AllowOnce,
            "deny" | "deny_once" => Choice::DenyOnce,
            _ => return Err("Use Approve or Deny for this request only."),
        };
        if !self.allowed_decisions.contains(&decision) {
            return Err("The requested one-time decision is unavailable for this permission.");
        }
        Ok(PermissionDecision {
            request_id: self.request_id.clone(),
            request_generation: self.request_generation.clone(),
            decision,
            matcher_id: None,
            expected_policy_revision: None,
            confirm_global: false,
        })
    }
}
