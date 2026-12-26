//! Durable identity for consumed clarification and permission responses.
//!
//! Provider tool-call ids are not globally unique: a provider may reuse the
//! same id in a later round. Response-control state must therefore bind a
//! consumed response to the concrete tool-result message (and, for typed
//! permissions, its server-issued generation), rather than to the provider id
//! alone.

use serde::{Deserialize, Serialize};

use super::{Message, Role, Session};

/// Legacy id-only ledger retained for reading sessions written by older
/// binaries. New writes also carry [`CONSUMED_RESPONSE_OCCURRENCES_KEY`].
pub const CONSUMED_CLARIFICATION_IDS_KEY: &str = "clarification.consumed_tool_call_ids";

/// Versioned occurrence-aware response ledger.
pub const CONSUMED_RESPONSE_OCCURRENCES_KEY: &str =
    "clarification.consumed_response_occurrences.v1";

/// The retained result message can park for another permission generation.
pub const PERMISSION_REPARKED_AT_KEY: &str = "permission_reparked_at";

/// A committed one-shot answer whose exact resume has not entered execution.
pub const ONCE_RESPONSE_HANDOFF_KEY: &str = "permission.once_response_handoff.v1";

/// The generation whose exact continuation claim committed to this result.
pub const PERMISSION_CONTINUATION_CLAIM_KEY: &str = "permission.continuation_claim.v1";
/// The exact typed response selected by the current clarification handoff.
pub const PENDING_PERMISSION_CONTINUATION_KEY: &str = "permission.pending_continuation.v1";
pub const CLARIFICATION_RESUME_PENDING_KEY: &str = "clarification_resume_pending";
pub const CONCLUSION_WITH_OPTIONS_RESUME_PENDING_KEY: &str =
    "conclusion_with_options_resume_pending";

/// Identity of one concrete pending-response occurrence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseOccurrence {
    pub tool_call_id: String,
    pub tool_result_message_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_generation: Option<String>,
}

impl ResponseOccurrence {
    fn matches_permission_result(&self, message: &Message, generation: &str) -> bool {
        message.role == Role::Tool
            && message.id == self.tool_result_message_id
            && message.tool_call_id.as_deref() == Some(self.tool_call_id.as_str())
            && permission_request_generation(message).as_deref() == Some(generation)
    }

    /// Record evidence alongside the decision in the guarded Main claim.
    pub fn record_continuation_claim(&self, session: &mut Session) -> bool {
        let Some(generation) = self.permission_generation.as_deref() else {
            return false;
        };
        let session_id = session.id.as_str();
        let Some(metadata) = session
            .messages
            .iter_mut()
            .rev()
            .find(|message| self.matches_permission_result(message, generation))
            .and_then(|message| message.metadata.as_mut())
            .and_then(serde_json::Value::as_object_mut)
        else {
            return false;
        };
        let Some(receipt) = metadata.get("permission_decision_receipt") else {
            return false;
        };
        if receipt["session_id"].as_str() != Some(session_id)
            || receipt["decision"]["request_id"].as_str() != Some(self.tool_call_id.as_str())
            || receipt["decision"]["request_generation"].as_str() != Some(generation)
        {
            return false;
        }
        metadata.insert(
            PERMISSION_CONTINUATION_CLAIM_KEY.into(),
            serde_json::Value::String(generation.to_owned()),
        );
        true
    }

    pub fn has_continuation_claim(&self, session: &Session) -> bool {
        self.permission_generation
            .as_deref()
            .is_some_and(|generation| {
                session.messages.iter().rev().any(|message| {
                    self.matches_permission_result(message, generation)
                        && message
                            .metadata
                            .as_ref()
                            .and_then(|metadata| metadata.get(PERMISSION_CONTINUATION_CLAIM_KEY))
                            .and_then(serde_json::Value::as_str)
                            == Some(generation)
                })
            })
    }
}

/// Read the typed permission generation preserved on a tool-result message.
///
/// While the request is pending it lives in the synthesized JSON content.
/// Once answered, the response path preserves it in non-model-visible message
/// metadata before replacing that content with the selected response.
pub fn permission_request_generation(message: &Message) -> Option<String> {
    message
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("permission_request"))
        .and_then(|request| request.get("request_generation"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|generation| !generation.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| {
            serde_json::from_str::<serde_json::Value>(&message.content)
                .ok()?
                .get("permission_request")?
                .get("request_generation")?
                .as_str()
                .map(str::trim)
                .filter(|generation| !generation.is_empty())
                .map(ToOwned::to_owned)
        })
}

/// Return the latest concrete tool-result occurrence for `tool_call_id`.
pub fn latest_response_occurrence(
    session: &Session,
    tool_call_id: &str,
) -> Option<ResponseOccurrence> {
    let message = session
        .messages
        .iter()
        .rev()
        .find(|message| message.tool_call_id.as_deref() == Some(tool_call_id))?;
    Some(ResponseOccurrence {
        tool_call_id: tool_call_id.to_string(),
        tool_result_message_id: message.id.clone(),
        permission_generation: permission_request_generation(message),
    })
}

pub fn pending_permission_occurrence(session: &Session) -> Option<ResponseOccurrence> {
    let pending = session.pending_question.as_ref()?;
    let occurrence = latest_response_occurrence(session, &pending.tool_call_id)?;
    occurrence
        .permission_generation
        .is_some()
        .then_some(occurrence)
}

/// Read the issuing Host's clock for this specific parked operation.
/// Missing on older approvals and standalone SDK requests. The next
/// permission gate replaces the payload even when it reuses the result ID.
pub fn pending_permission_since(session: &Session) -> Option<chrono::DateTime<chrono::Utc>> {
    let pending = session.pending_question.as_ref()?;
    if pending.source != super::PendingQuestionSource::PauseTool {
        return None;
    }
    let result =
        session.messages.iter().rev().find(|message| {
            message.tool_call_id.as_deref() == Some(pending.tool_call_id.as_str())
        })?;
    let payload = serde_json::from_str::<serde_json::Value>(&result.content).ok()?;
    let since = payload.get("approval_started_at")?.as_str()?.parse().ok()?;
    let request = &payload["permission_request"];
    let generation = request["request_generation"].as_str()?;
    if result.role != Role::Tool
        || payload["status"] != "awaiting_permission_approval"
        || request["session_id"] != session.id
        || request["request_id"] != pending.tool_call_id
        || generation.trim().is_empty()
        || result.metadata.as_ref().is_some_and(|meta| {
            meta.get("permission_decision_receipt").is_some()
                || meta
                    .get("permission_request")
                    .is_some_and(|stored| stored["request_generation"] != generation)
        })
    {
        return None;
    }
    Some(since)
}

/// Only an undispatched automatic denial belongs to the deadline worker.
/// Owner and Supervisor decisions keep their own retry authority.
pub fn pending_timeout_handoff(session: &Session) -> Option<ResponseOccurrence> {
    let marker = session.metadata.get(ONCE_RESPONSE_HANDOFF_KEY)?;
    let occurrence: ResponseOccurrence = serde_json::from_str(marker).ok()?;
    let generation = occurrence.permission_generation.as_deref()?;
    let message = session
        .messages
        .iter()
        .rev()
        .find(|m| m.id == occurrence.tool_result_message_id)?;
    (session.pending_question.is_none()
        && message
            .metadata
            .as_ref()?
            .get("permission_timeout_generation")?
            .as_str()?
            == generation
        && pending_permission_continuation(session).as_ref() == Some(&occurrence))
    .then_some(occurrence)
}

/// The newest consumed typed response owns the current pending resume.
pub fn pending_permission_continuation(session: &Session) -> Option<ResponseOccurrence> {
    let pending = session
        .metadata
        .get(CLARIFICATION_RESUME_PENDING_KEY)
        .or_else(|| {
            session
                .metadata
                .get(CONCLUSION_WITH_OPTIONS_RESUME_PENDING_KEY)
        });
    if session.pending_question.is_some() || pending.map(String::as_str) != Some("true") {
        return None;
    }
    let occurrence: ResponseOccurrence =
        serde_json::from_str(session.metadata.get(PENDING_PERMISSION_CONTINUATION_KEY)?).ok()?;
    let consumed: Vec<ResponseOccurrence> =
        serde_json::from_str(session.metadata.get(CONSUMED_RESPONSE_OCCURRENCES_KEY)?).ok()?;
    (occurrence.permission_generation.is_some()
        && consumed.last() == Some(&occurrence)
        && latest_response_occurrence(session, &occurrence.tool_call_id).as_ref()
            == Some(&occurrence))
    .then_some(occurrence)
}

/// Compare the response mutation against the pending occurrence in durable Main.
pub fn consumed_pending_permission(
    before: &Session,
    after: &Session,
) -> Option<ResponseOccurrence> {
    let occurrence = pending_permission_occurrence(before)?;
    if after.pending_question.is_some()
        || latest_response_occurrence(after, &occurrence.tool_call_id).as_ref() != Some(&occurrence)
    {
        return None;
    }
    let consumed = |session: &Session| {
        session
            .metadata
            .get(CONSUMED_RESPONSE_OCCURRENCES_KEY)
            .and_then(|encoded| serde_json::from_str::<Vec<ResponseOccurrence>>(encoded).ok())
            .is_some_and(|occurrences| occurrences.contains(&occurrence))
    };
    (!consumed(before) && consumed(after)).then_some(occurrence)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reused_tool_call_id_has_distinct_occurrence_and_generation() {
        let mut session = Session::new("session", "model");
        for (message_id, generation) in [("result-old", "old"), ("result-new", "new")] {
            let mut result = Message::tool_result(
                "reused",
                serde_json::json!({
                    "permission_request": { "request_generation": generation }
                })
                .to_string(),
            );
            result.id = message_id.to_string();
            session.add_message(result);
        }

        assert_eq!(
            latest_response_occurrence(&session, "reused"),
            Some(ResponseOccurrence {
                tool_call_id: "reused".to_string(),
                tool_result_message_id: "result-new".to_string(),
                permission_generation: Some("new".to_string()),
            })
        );
    }
}
