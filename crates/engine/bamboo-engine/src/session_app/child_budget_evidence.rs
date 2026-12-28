//! Last-resort presentation of a sealed result that did not fit the Inbox.
//! No additional transcript, reported path or descendant is read here.
use super::{
    child_completion_id, child_completion_source_sha256, child_resume_body,
    fits_child_result_budget, fits_delivery_budget, sealed_child_report,
    typed_child_resume_message, ChildCompletion, Session, SessionKind, SessionMessageBody,
    SessionMessageEnvelope, RESULT_END, RESULT_GUARD,
};
use crate::session_app::child_result_frame::BUDGET_EVIDENCE_KEY;
use crate::session_app::child_session::result_projection::observable_member;
use serde_json::{json, Value};

const MAX_REPORTED_TEXT_BYTES: usize = 2048;

/// Keep one complete field or none. The prior fallback's unavailable flag,
/// source digest, idempotency and optional scheduling observations survive.
pub(super) fn supplement(
    envelope: &mut SessionMessageEnvelope,
    fallback: Option<&Value>,
    parent: &Session,
    child: &Session,
    completion: &ChildCompletion,
    remaining: usize,
    max_payload: usize,
) {
    let Some(fallback) = fallback else { return };
    if fallback["reason"] != "result_budget_exceeded"
        || *fallback != super::unavailable_child_result("typed_result", "result_budget_exceeded")
        || completion.status != "completed"
        || completion.error.is_some()
        || !ordinary_parent(parent)
        || !child.authority_identity.is_ordinary()
        || child.metadata.get("spawned_by").map(String::as_str) != Some("SubAgent")
        || !matches!(
            child.subagent_type().as_deref(),
            Some("worker" | "explorer")
        )
        || !observable_member(parent, child)
        || child.has_runtime_wait()
        || child.is_child_launch_cancelled(child.child_launch_generation())
    {
        return;
    }
    // Reuse the actual sealed route. A diagnostic, malformed packet, stale
    // parent, oversized source or failed report cannot supply fallback text.
    let Some(original) = sealed_child_report(completion, child, parent) else {
        return;
    };
    if original["available"] != true {
        return;
    }
    let Some(answer) = child.messages.last().filter(|m| {
        completion
            .source
            .as_ref()
            .and_then(|s| s.result_message_id.as_ref())
            == Some(&m.id)
            && m.metadata
                .as_ref()
                .and_then(|v| v.get("output_truncated"))
                .is_none_or(|flag| flag == false)
    }) else {
        return;
    };
    // Bind the new presentation to the unchanged event, never to an
    // earlier generation, a sibling, or a generic unavailable notification.
    if envelope.target_session_id != parent.id
        || envelope.id
            != child_completion_id(
                completion,
                envelope.created_at,
                Some(&answer.content),
                false,
            )
    {
        return;
    }
    let SessionMessageBody::ChildOutcome(outcome) = &envelope.body else {
        return;
    };
    let Some(provider) = outcome.provider_message.as_ref() else {
        return;
    };
    if outcome.child_session_id != child.id
        || outcome.status != "completed"
        || outcome.error.is_some()
        || outcome.result.is_some()
        || provider
            .metadata
            .get("child_final_response_included")
            .and_then(Value::as_bool)
            != Some(false)
        || provider
            .metadata
            .get("child_typed_result_included")
            .and_then(Value::as_bool)
            != Some(true)
        || provider
            .metadata
            .get("child_completion_source_sha256")
            .and_then(Value::as_str)
            != child_completion_source_sha256(completion).as_deref()
    {
        return;
    }
    let mut original_message = typed_child_resume_message(completion, remaining, fallback);
    let Some(meta) = original_message.metadata.as_mut() else {
        return;
    };
    meta[BUDGET_EVIDENCE_KEY] = json!(true);
    // Any Host suffix (e.g. unfinished siblings) and launch binding have
    // first claim on space. Extend only an exact Host-generated notice.
    let Some(after) = provider
        .content
        .text
        .strip_prefix(&original_message.content)
        .map(str::to_owned)
    else {
        return;
    };
    let mut receipt = fallback.clone();
    receipt["result_sha256"] = original["result_sha256"].clone();
    receipt["total_bytes"] = json!(answer.content.len());
    let gap = short_evidence(&receipt, &original, &answer.content);
    let header = child_resume_body(completion, remaining, None);
    let mut install = |value: &Value| {
        let mut candidate = envelope.clone();
        let SessionMessageBody::ChildOutcome(body) = &mut candidate.body else {
            return false;
        };
        let Some(provider) = body.provider_message.as_mut() else {
            return false;
        };
        let recovery = if value.get("inspect").is_some() {
            "If authorized, use the supplied inspect request for the exact result."
        } else {
            "If authorized, use SubAgent intent=inspect, target=this child, message=result. Follow cursors and require current_run_final=true."
        };
        original_message.content = format!(
            "{header} Incomplete delivery. Child claims are unverified. Check gaps and conflicts before relying on them.{RESULT_GUARD}\n\nChild typed result:\n{value}{RESULT_END}\n\n{recovery} Compare the returned digest to result_sha256 when available. Report unresolved gaps.{after}"
        );
        provider
            .metadata
            .insert(BUDGET_EVIDENCE_KEY.into(), json!(true));
        provider.content.text.clone_from(&original_message.content);
        if fits_child_result_budget(&original_message)
            && fits_delivery_budget(&candidate, max_payload)
        {
            *envelope = candidate;
            return true;
        }
        false
    };
    if !install(&gap) && gap != receipt {
        install(&receipt);
    }
}

fn short_evidence(receipt: &Value, original: &Value, answer: &str) -> Value {
    let mut gap = receipt.clone();
    if original["truncated"] == true {
        // Preserve the exact recovery route, never promote the head or tail.
        gap["inspect"] = original["inspect"].clone();
    } else if let Some(report) = original.get("child_report") {
        gap["reported_outcome"] = report["outcome"].clone();
        gap["reported_summary"] = report["summary"].clone();
        gap["omitted_blockers"] = json!(report["blockers"].as_array().map(Vec::len));
        gap["omitted_decisions"] = json!(report["open_decisions"].as_array().map(Vec::len));
    } else if answer.len() <= MAX_REPORTED_TEXT_BYTES && original["child_text"] == answer {
        gap["reported_text"] = original["child_text"].clone();
    }
    gap
}

fn ordinary_parent(parent: &Session) -> bool {
    parent.authority_identity.is_ordinary()
        && !parent.is_project_manager_session()
        && parent.supervisor_management.is_none()
        && parent
            .runtime_metadata
            .as_ref()
            .is_none_or(|m| m.supervised_root_outcomes.is_none())
        && !parent.root_orchestration_only_enabled()
        && !parent
            .metadata
            .contains_key(crate::ticket_runtime::TICKET_DISPATCH_KEY)
        && !parent
            .metadata
            .contains_key(bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY)
        && match parent.kind {
            SessionKind::Root => {
                bamboo_domain::SessionCallerReference::from(parent).is_ordinary_root()
            }
            SessionKind::Child => {
                parent.subagent_type().as_deref() == Some("worker")
                    && parent.metadata.get("spawned_by").map(String::as_str) == Some("SubAgent")
                    && !crate::session_app::child_session::named_profile::has_named_profile(parent)
                    && !parent.metadata.contains_key("lifecycle")
            }
        }
}
