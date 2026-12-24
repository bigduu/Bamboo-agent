//! Recover a previous team's ordered roles from already admitted notifications.
//! Do not retain a second roster or turn a persisted result into permission.
use super::parent_work::{
    admitted_outcome, followup_route, ordinary_terminal_sibling, MAX_CANDIDATES,
};
use crate::runtime::execution::ChildCompletionSource;
use crate::session_app::child_session::{named_profile, ChildSessionPort};
use bamboo_domain::{Message, Role, Session, SessionCallerReference, SessionMessageBody};
use bamboo_orchestration::worker_matching::{assess, Route};
use serde_json::json;
use sha2::{Digest, Sha256};

#[derive(Debug)]
pub(crate) struct TeamMember {
    pub target: String,
    pub role: &'static str,
}

/// Only the first decision on a fresh human request gets this observation.
/// No prompt parsing, timers, activation on idle, or waiting for outcomes.
fn request_input(parent: &Session) -> Option<&Message> {
    let msg = parent.messages.last()?;
    if !bamboo_domain::is_new_user_request(msg)
        || msg.compressed
        || !SessionCallerReference::from(parent).is_ordinary_root()
        || parent.is_project_manager_session()
        || parent.session_inbox_admission().is_none()
    {
        return None;
    }
    Some(msg)
}

pub(crate) fn starts_request(parent: &Session) -> bool {
    let Some(msg) = request_input(parent) else {
        return false;
    };
    if msg
        .metadata
        .as_ref()
        .is_some_and(|m| m.get("session_message").is_some())
    {
        return super::child_completion_recovery::inbox_envelope(msg).is_some_and(|envelope| {
            envelope.target_session_id == parent.id
                && envelope.id.as_str() == msg.id
                && envelope.is_human_interactive_input()
                && parent
                    .session_inbox_admission()
                    .is_some_and(|a| a.contains(&envelope.id))
        });
    }
    true
}

/// Compaction marks messages compressed; their typed admission remains valid.
/// Scan at most one batch, never the whole team tree or any archived text.
pub(super) fn previous_members(parent: &Session) -> Vec<(String, &Message)> {
    let mut members = Vec::new();
    for msg in parent
        .messages
        .iter()
        .rev()
        .skip(1)
        .take(bamboo_domain::session::inbox::SESSION_INBOX_ADMITTED_CAPACITY)
    {
        if bamboo_domain::is_new_user_request(msg) {
            break;
        }
        if msg.role != Role::User
            || !msg
                .metadata
                .as_ref()
                .is_some_and(|m| m["runtime_kind"] == "child_completion_resume")
        {
            continue;
        }
        let Some(outcome) = admitted_outcome(parent, msg) else {
            continue;
        };
        let SessionMessageBody::ChildOutcome(body) = outcome.body else {
            continue;
        };
        let id = body.child_session_id;
        if body.status != "completed"
            || id.len() > 128
            || id.is_empty()
            || !id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
            || members.iter().any(|(seen, _)| seen == &id)
        {
            continue;
        }
        members.push((id, msg));
        if members.len() == MAX_CANDIDATES {
            break;
        }
    }
    members
}

fn matching_role(parent: &Session, child: &Session, msg: &Message) -> Option<&'static str> {
    if !ordinary_terminal_sibling(parent, child, "completed")
        || child.metadata.contains_key("lifecycle")
        || child.last_run_error().is_some()
        || child.is_child_launch_cancelled(child.child_launch_generation())
    {
        return None;
    }
    let role = match child.subagent_type().as_deref()? {
        "worker" => "worker",
        "explorer" => "explorer",
        "reviewer" => "reviewer",
        "implementer" => "implementer",
        _ => return None,
    };
    let source = ChildCompletionSource::from_committed_session(child)?;
    let meta = msg.metadata.as_ref()?;
    if !source.matches_parent(child, parent)
        || (meta["child_completion_source"] != json!(source)
            && meta["child_completion_source_sha256"]
                != hex::encode(Sha256::digest(serde_json::to_vec(&source).ok()?)))
    {
        return None;
    }
    Some(role)
}

pub(crate) async fn reusable_team(
    port: &dyn ChildSessionPort,
    parent: &Session,
) -> Vec<TeamMember> {
    // A regular turn with no team should never deserialize its input
    // envelope (which can contain large multimodal parts) or touch storage.
    if request_input(parent).is_none() {
        return vec![];
    }
    let previous = previous_members(parent);
    if previous.is_empty() || !starts_request(parent) {
        return vec![];
    }
    let Some(unavailable) = port.unavailable_team_members(parent).await else {
        return vec![];
    };
    let mut team = Vec::new();
    for (id, msg) in previous {
        let Ok(child) = port.load_child_for_parent(&parent.id, &id).await else {
            continue;
        };
        if child.id != id {
            continue;
        }
        let Some(role) = matching_role(parent, &child, msg) else {
            continue;
        };
        let Ok(profile) = named_profile::named_profile_tool_names(&child) else {
            continue;
        };
        let access = followup_route(port, parent, &child, Some(&unavailable), true).await;
        if assess(&child, access, None, profile.as_deref()).route == Route::ContinueAssignment {
            team.push((child.created_at, TeamMember { target: id, role }));
        }
    }
    team.sort_by_key(|(birth, _)| *birth);
    team.into_iter().map(|(_, member)| member).collect()
}

#[cfg(test)]
mod tests {
    use super::super::{child_completion_envelope, runtime_resume_message, ChildCompletion};
    use super::*;
    use bamboo_domain::SessionMessageId;

    fn fixture() -> (Session, Session) {
        let mut parent = Session::new("parent", "model");
        parent.add_message(Message::user("old batch"));
        let mut child = Session::new_child_of("west", &parent, "model", "Private work");
        child.set_subagent_type("worker");
        child.advance_child_launch_generation().unwrap();
        child
            .metadata
            .insert("assignment_prompt".into(), "private assignment".into());
        child.add_message(Message::user("private assignment"));
        child.add_message(Message::assistant("private result", None));
        child.set_last_run_status("completed");
        ChildCompletionSource::prepare(&mut child, "run", &Default::default());
        let completion = ChildCompletion {
            parent_session_id: parent.id.clone(),
            child_session_id: child.id.clone(),
            status: "completed".into(),
            error: None,
            completed_at: chrono::Utc::now(),
            source: Some(ChildCompletionSource::from_committed_session(&child).unwrap()),
        };
        let presentation = runtime_resume_message(&completion, 0, Some("private result"));
        let envelope = child_completion_envelope(
            &completion,
            child.created_at,
            Some("private result".into()),
            &presentation,
        );
        let mut msg = envelope.to_provider_message().unwrap();
        msg.compressed = true;
        msg.compressed_by_event_id = Some("summary".to_owned());
        msg.compression_level = 1;
        parent.add_message(msg);
        parent.session_inbox_admission_mut().record(envelope.id, 1);
        parent.add_message(Message::user("next batch"));
        (
            serde_json::from_slice(&serde_json::to_vec(&parent).unwrap()).unwrap(),
            child,
        )
    }

    #[test]
    fn prior_team_rechecks_source_lifetime_and_role_after_reload() {
        let (parent, child) = fixture();
        let candidates = previous_members(&parent);
        assert_eq!(candidates.len(), 1);
        let (id, msg) = &candidates[0];
        assert_eq!(id, "west");
        assert_eq!(matching_role(&parent, &child, msg), Some("worker"));
        let mut other = child.clone();
        other.created_at += chrono::Duration::seconds(1);
        ChildCompletionSource::prepare(&mut other, "replacement", &Default::default());
        assert!(matching_role(&parent, &other, msg).is_none());
        let mut changed = child.clone();
        changed.parent_created_at = None;
        assert!(matching_role(&parent, &changed, msg).is_none());
        let mut changed = child.clone();
        changed.set_last_run_status("error");
        assert!(matching_role(&parent, &changed, msg).is_none());
        let mut changed = child;
        changed.set_subagent_type("untrusted-role");
        assert!(matching_role(&parent, &changed, msg).is_none());
    }

    #[test]
    fn prior_team_never_enters_the_next_unrelated_turn_or_an_internal_wake() {
        let (mut parent, _) = fixture();
        assert!(starts_request(&parent));
        let mut missing = parent.clone();
        *missing.session_inbox_admission_mut() = Default::default();
        missing
            .session_inbox_admission_mut()
            .record(SessionMessageId::new(), 1);
        assert!(previous_members(&missing).is_empty());
        let mut edited = parent.clone();
        edited.messages[1].content.push('!');
        assert!(previous_members(&edited).is_empty());
        let mut wake = parent.clone();
        wake.messages.pop();
        assert!(!starts_request(&wake));
        parent.add_message(Message::assistant("done", None));
        assert!(!starts_request(&parent));
        parent.add_message(Message::user("new topic"));
        assert!(previous_members(&parent).is_empty());
    }
}
