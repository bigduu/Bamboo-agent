//! A completion is still a durable, readable parent outcome. A proven
//! independent reply need not start another model turn in an idle Root.
use super::{
    child_completion_recovery, inbox_gate_closed, ordinary_child_replay_candidate, read_goal_state,
    AgentStatus, AgentStatusState, ChildCompletion, ChildCompletionCoordinator,
    ChildCompletionSource, ReleasedWaitEvidence, Session, SessionKind,
};
use bamboo_domain::Role;

fn ordinary_member(child: &Session) -> bool {
    ordinary_child_replay_candidate(child)
        && child.authority_identity.is_ordinary()
        && child.supervisor_management.is_none()
        && child
            .metadata
            .get("spawned_by")
            .is_some_and(|s| s == "SubAgent")
        && matches!(
            child.subagent_type().as_deref(),
            Some("worker" | "explorer")
        )
        && child.last_run_status().as_deref() == Some("completed")
        && child.last_run_error().is_none()
        && !child.has_pending_question()
        && !child.metadata.contains_key("runtime.suspend_reason")
        && read_goal_state(child).is_none()
}

pub(super) fn predecessor(child: &Session) -> Option<ChildCompletionSource> {
    if !ordinary_member(child) {
        return None;
    }
    let source = ChildCompletionSource::from_committed_session(child)?;
    let last = child.messages.last()?;
    (source.result_message_id.as_ref() == Some(&last.id)).then_some(source)
}

fn idle_owner(parent: &Session) -> bool {
    parent.kind == SessionKind::Root
        && parent.authority_identity.is_ordinary()
        && !parent.is_project_manager_session()
        && parent.supervisor_management.is_none()
        && !crate::ticket_runtime::is_managed_work_root(parent)
        && parent.last_run_status().as_deref() == Some("completed")
        && parent.last_run_error().is_none()
        && !parent.has_runtime_wait()
        && !parent.has_pending_question()
        && !inbox_gate_closed(parent)
        && !parent.metadata.contains_key("runtime.suspend_reason")
        && read_goal_state(parent).is_none()
        && parent.agent_runtime_state.as_ref().is_some_and(|runtime| {
            matches!(
                runtime.status,
                AgentStatusState::Completed | AgentStatusState::Idle
            ) && runtime.suspension.is_none()
                && runtime.tools.active_tool_calls == 0
        })
}

// Only read the other endpoint's control plane. The full exchange is
// verified against both stored lifetimes before any scheduling change.
fn sender(child: &Session) -> Option<String> {
    let latest = child.messages.iter().rev().find(|m| m.role == Role::User)?;
    child.session_inbox_admission()?.receipt_for(&latest.id)?;
    let incoming = child_completion_recovery::inbox_envelope(latest)?;
    let bamboo_domain::SessionMessageSource::Session { session_id } = &incoming.source else {
        return None;
    };
    (incoming.kind == bamboo_domain::SessionMessageKind::PeerMessage
        && incoming.target_session_id == child.id
        && bamboo_domain::is_matching_session_message(latest, &incoming))
    .then(|| session_id.clone())
}

fn other_tree(child: &Session, peer: &Session) -> bool {
    peer.id != child.id
        && peer.id != child.root_session_id
        && peer.root_session_id != child.root_session_id
        && (peer.kind == SessionKind::Root || !peer.root_session_id.is_empty())
        && peer.authority_identity.is_ordinary()
        && !peer.is_project_manager_session()
        && peer.supervisor_management.is_none()
        && !crate::ticket_runtime::is_managed_work_root(peer)
        && !peer
            .metadata
            .contains_key(crate::ticket_runtime::TICKET_DISPATCH_KEY)
}

impl ChildCompletionCoordinator {
    // A successor can reserve before the previous publication reaches the
    // parent. Match that exact source, never an earlier task by the same Child.
    pub(super) async fn prior_result_accounted_for(
        &self,
        parent: &Session,
        source: &ChildCompletionSource,
    ) -> bool {
        match self.find_child_delivery(parent, Some(source)).await {
            Ok(Some((_, true))) => true,
            Ok(Some((pending, false))) => {
                let Some(inbox) = self.agent.session_inbox() else {
                    return false;
                };
                let Ok(Some(receipt)) = inbox.existing_staged_delivery(&pending).await else {
                    return false;
                };
                // Continue only a grant that was already deferred. An ordinary
                // pending task result must wake its owner.
                matches!(
                    inbox.defer_child_outcome(&parent.id, &receipt, false).await,
                    Ok(true)
                )
            }
            _ => false,
        }
    }

    pub(super) async fn independent_peer_completion(
        &self,
        parent: &Session,
        child: &Session,
        completion: &ChildCompletion,
    ) -> bool {
        let Some(source) = completion.source.as_ref() else {
            return false;
        };
        if !idle_owner(parent)
            || !ordinary_member(child)
            || child.root_session_id != parent.id
            || child.parent_created_at != Some(parent.created_at)
            || !source.matches_parent(child, parent)
        {
            return false;
        }
        let previous = {
            let runners = self.agent_runners.read().await;
            let Some(runner) = runners.get(&child.id) else {
                return false;
            };
            if !runner.child_completion_publication_is_live(source)
                // Native Child teardown stamps the status and timestamp. The
                // exact-finalizer token belongs to the Root execution path.
                || runner.completed_at.is_none()
                || !matches!(runner.status, AgentStatus::Completed)
            {
                return false;
            }
            let Some(previous) = runner.inbox_predecessor.clone() else {
                return false;
            };
            previous
        };
        let Some(peer_id) = sender(child) else {
            return false;
        };
        if !self.prior_result_accounted_for(parent, &previous).await
            || !matches!(
                self.released_wait_evidence(parent, child, completion).await,
                Ok(ReleasedWaitEvidence::Absent)
            )
        {
            return false;
        }
        let Ok(Some(peer)) = self.storage.load_runtime_control_plane(&peer_id).await else {
            return false;
        };
        peer.id == peer_id
            && other_tree(child, &peer)
            && source
                .independent_peer(child, &previous, peer.created_at)
                .as_deref()
                == Some(peer_id.as_str())
    }

    pub(super) async fn peer_owner_still_idle(&self, parent: &Session) -> bool {
        idle_owner(parent)
            && self
                .agent_runners
                .read()
                .await
                .get(&parent.id)
                .is_none_or(|r| {
                    r.exact_execution_finalized() && matches!(r.status, AgentStatus::Completed)
                })
    }
}
