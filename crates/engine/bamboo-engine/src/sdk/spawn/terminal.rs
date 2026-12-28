//! Reconcile Host wait ownership and hand off only work newer than the
//! execution's last safe admission boundary.
use super::*;
use bamboo_agent_core::Session;

type Execution = crate::runtime::runner::Result<()>;

pub(super) struct Outcome {
    pub(super) status: String,
    pub(super) error: Option<String>,
    pub(super) parent_question_handoff: bool,
}

pub(super) async fn reconcile(
    agent: &crate::Agent,
    session: &mut Session,
    session_id: &str,
    activation_run_id: &str,
    result: &Execution,
    timeout_reason: &RwLock<Option<String>>,
) -> Outcome {
    // Actor execution owns provider I/O, but the host remains authoritative
    // for child/Bash wait ownership. Explicit SessionInbox steering may
    // interrupt one reasoning gate without clearing that durable wait.
    // Reconcile the newest host control-plane state before terminal mapping
    // so a still-armed wait re-suspends, while a concurrent completion that
    // cleared it wins over this task's stale snapshot.
    let durable_child = match agent.storage().load_session(session_id).await {
        Ok(persisted) => persisted,
        Err(error) => {
            tracing::warn!(
                session_id = %session_id,
                %error,
                "could not reconcile host-persisted Child control plane after actor execution; preserving in-memory state"
            );
            None
        }
    };
    let durable_wait = durable_child.as_ref().map(host_wait_snapshot);
    reconcile_actor_host_wait(session, durable_wait, activation_run_id);
    // The actor frame pump may have registered a nested Host wait just
    // before its Worker completed. Keep this Run nonterminal even if a
    // fast grandchild already cleared that durable wait and admitted a
    // successor. This marker is never persisted: the Host wait snapshot
    // above alone decides which wait, if any, survives final save.
    let nested_wait_handoff = session
        .metadata
        .remove("runtime.actor_nested_wait_handoff")
        .is_some_and(|value| value == "true");
    // The Host ACKed a canonical direct-parent question while this Run
    // held an older Child snapshot. Read the current durable question and
    // suspend state for this boundary; the final LockedSessionStore save
    // repeats the reconciliation under its session lock, including a fast
    // answer that may commit after this read. Keep the handoff marker until
    // that save consumes it, and never let this old Run publish a terminal
    // ChildCompletion even if the answer already cleared the pending ask.
    let parent_question_handoff = session
        .metadata
        .get("runtime.actor_parent_question_handoff")
        .is_some_and(|value| value == "true");
    if parent_question_handoff {
        if let Some(durable) = durable_child.as_ref() {
            session
                .pending_question
                .clone_from(&durable.pending_question);
            match durable.metadata.get("runtime.suspend_reason") {
                Some(reason) => {
                    session
                        .metadata
                        .insert("runtime.suspend_reason".into(), reason.clone());
                }
                None => {
                    session.metadata.remove("runtime.suspend_reason");
                }
            }
        }
    }

    let timeout_error = timeout_reason.read().await.clone();

    classify(
        result,
        timeout_error,
        parent_question_handoff,
        nested_wait_handoff || session.has_runtime_wait(),
    )
}

fn classify(
    result: &Execution,
    timeout_error: Option<String>,
    parent_question_handoff: bool,
    waiting: bool,
) -> Outcome {
    // A parent question keeps its own suspension even if execution failed.
    // Other waits keep a successful run nonterminal until the successor finishes.
    let suspended_non_terminal = parent_question_handoff || (result.is_ok() && waiting);
    let (status, error) = if let Some(reason) = timeout_error {
        ("timeout".to_string(), Some(reason))
    } else if suspended_non_terminal {
        ("suspended".to_string(), None)
    } else {
        match result {
            Ok(_) => ("completed".to_string(), None),
            Err(e @ bamboo_agent_core::AgentError::Cancelled) => {
                ("cancelled".to_string(), Some(e.to_string()))
            }
            Err(e) => ("error".to_string(), Some(e.to_string())),
        }
    };

    Outcome {
        status,
        error,
        parent_question_handoff,
    }
}

pub(super) async fn request_successor(
    agent: &crate::Agent,
    session: &mut Session,
    session_id: &str,
) {
    // Rolling-upgrade producers may have written the legacy queue after the
    // final provider boundary. Move those values into the durable typed
    // inbox, but deliberately do not claim/ack them in terminal cleanup:
    // they have not been presented to reasoning and require a successor.
    let legacy_migration = crate::runtime::runner::state_bridge::migrate_legacy_pending_only(
        session,
        Some(agent.storage()),
        Some(agent.persistence()),
        agent.session_inbox(),
    )
    .await;
    let pending_boundary_generation = session
        .session_inbox_admission()
        .and_then(|state| state.pending_activation_generation());

    let pending_generation = pending_boundary_generation.max(legacy_migration.highest_generation);
    if let (Some(generation), Some(router)) = (pending_generation, agent.activation_router()) {
        let activation_ready = if let Some(inbox) = agent.session_inbox() {
            match inbox
                .mark_activation_eligible(
                    session_id,
                    generation,
                    bamboo_domain::SessionActivationPolicy::InterruptSpecificWait,
                )
                .await
            {
                Ok(()) => true,
                Err(error) => {
                    tracing::error!(
                        session_id = %session_id,
                        %error,
                        "failed to persist unadmitted SessionInbox activation watermark"
                    );
                    false
                }
            }
        } else {
            false
        };
        if activation_ready {
            if let Err(error) = bamboo_domain::SessionActivationPort::request_activation(
                router.as_ref(),
                session_id,
                generation,
            )
            .await
            {
                tracing::error!(
                    session_id = %session_id,
                    %error,
                    "failed to hand unadmitted SessionInbox generation to activation router"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn timeout_and_question_take_priority_over_ordinary_waits() {
        use bamboo_agent_core::AgentError;
        for (result, base) in [
            (Ok(()), "completed"),
            (Err(AgentError::Cancelled), "cancelled"),
            (Err(AgentError::LLM("failed".into())), "error"),
        ] {
            for question in [false, true] {
                for wait in [false, true] {
                    let timed = classify(&result, Some("late".into()), question, wait);
                    assert_eq!(timed.status, "timeout");
                    assert_eq!(timed.error.as_deref(), Some("late"));
                    assert_eq!(timed.parent_question_handoff, question);
                    let regular = classify(&result, None, question, wait);
                    let suspended = question || (wait && base == "completed");
                    assert_eq!(regular.status, if suspended { "suspended" } else { base });
                    assert_eq!(
                        regular.error,
                        if suspended {
                            None
                        } else {
                            result.as_ref().err().map(ToString::to_string)
                        }
                    );
                }
            }
        }
    }
}
