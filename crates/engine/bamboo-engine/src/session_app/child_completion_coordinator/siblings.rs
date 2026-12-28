//! A callback can observe other terminal children before they acquire the
//! parent lock. Prepare those deliveries before clearing the wait. Admit them
//! only after the reporting child's own outcome is durable.
use super::*;
use crate::{SessionMessenger, SessionMessengerAdmission};

#[derive(Default)]
pub(super) struct Siblings {
    pub(super) join_siblings: bool,
    pub(super) may_refresh: bool,
    pub(super) ready_generation: Option<u64>,
    pub(super) sibling_envelopes: Vec<(String, SessionMessageEnvelope, Option<ChildResultSample>)>,
}

pub(super) enum BatchIssue {
    Unavailable(String),
    Refresh,
    Defer,
}

impl ChildCompletionCoordinator {
    async fn terminal_sibling(
        &self,
        parent: &Session,
        completion: &ChildCompletion,
        wait: &WaitingForChildrenState,
        child_id: &str,
    ) -> Option<(Session, ChildCompletion)> {
        // Recheck lineage before reading a transcript. Revalidate it on the
        // full snapshot in case an ID was recycled between the two reads.
        let control = self
            .storage
            .load_child_wait_session(parent, child_id, false)
            .await
            .ok()??;
        if !waited_child_matches_parent(&control, parent) {
            return None;
        }
        drop(control);
        let sibling = self
            .storage
            .load_child_wait_session(parent, child_id, true)
            .await
            .ok()??;
        if !waited_child_matches_parent(&sibling, parent)
            || !sibling
                .last_run_status()
                .as_deref()
                .is_some_and(is_terminal_child_status)
            || UnconfirmedChildStop::observe(parent, &sibling).is_some()
        {
            return None;
        }
        let source = self
            .current_child_wait_source(&sibling, parent, Some(wait))
            .await;
        let mut sibling_completion = ChildCompletion {
            parent_session_id: completion.parent_session_id.clone(),
            child_session_id: child_id.to_owned(),
            status: sibling.last_run_status().expect("terminal status checked"),
            error: sibling.last_run_error(),
            completed_at: sibling.updated_at,
            source: None,
        };
        let source_required = source.is_some() || child_requires_completion_source(&sibling);
        set_replayed_child_source(&mut sibling_completion, source, &sibling, parent);
        if source_required && sibling_completion.source.is_none() {
            return None;
        }
        Some((sibling, sibling_completion))
    }

    pub(super) async fn stage_siblings(
        &self,
        parent: &Session,
        completion: &ChildCompletion,
        wait: &WaitingForChildrenState,
        sender: &SessionMessenger,
        progress: &observation::Progress<'_>,
        batch: &mut Siblings,
    ) -> Result<(), BatchIssue> {
        let mut parent_run_id = None;
        let remaining_children = progress.remaining;
        for child_id in &wait.child_session_ids {
            if child_id == &completion.child_session_id
                || !progress.complete.contains(child_id.as_str())
            {
                continue;
            }
            let (sibling, sibling_completion) = self
                .terminal_sibling(parent, completion, wait, child_id)
                .await
                .ok_or_else(|| BatchIssue::Unavailable(child_id.clone()))?;
            let result = sibling_completion
                .source
                .as_ref()
                .and_then(|source| source.result(&sibling, parent));
            let mut typed_result = match self
                .project_child_completion(&sibling_completion, &sibling, parent)
                .await
            {
                Ok(projection) => projection,
                Err(error) => {
                    tracing::warn!(%error, %child_id,
                        "Sibling result publication failed; leaving wait armed");
                    return Err(BatchIssue::Defer);
                }
            };
            let mut presentation = completed_child_notice(
                parent,
                Some(&sibling),
                &sibling_completion,
                remaining_children,
                result.as_deref(),
                typed_result.as_ref(),
            );
            let previous_delivery = match self
                .legacy_child_delivery(parent, &sibling_completion)
                .await
            {
                Ok(delivery) => delivery,
                Err(error) => {
                    tracing::warn!(%child_id, %error,
                        "cannot verify historical sibling delivery; leaving wait armed");
                    return Err(BatchIssue::Defer);
                }
            };
            let mut envelope = child_completion_envelope(
                &sibling_completion,
                wait.registered_at,
                result.clone(),
                &presentation,
            );
            batch.join_siblings &= sibling_completion.status == "completed"
                && ordinary_child_replay_candidate(&sibling);
            batch.may_refresh = batch.may_refresh
                && !crate::session_app::child_session::named_profile::is_ticket_creator(&sibling);
            // A concurrent ACK can remove the pending envelope after
            // we loaded the parent. Its receipt only prompts a fresh
            // read. The transcript, source and wait still have to match.
            if batch.may_refresh
                && batch.join_siblings
                && sibling_completion.source.is_some()
                && !matches!(previous_delivery, Some((_, true)))
                && sender
                    .inbox()
                    .was_admitted(&parent.id, &envelope.id)
                    .await
                    .unwrap_or(false)
            {
                return Err(BatchIssue::Refresh);
            }
            batch.join_siblings = batch.join_siblings
                && match &previous_delivery {
                    Some((previous, admitted)) if previous.created_at >= wait.registered_at => {
                        if *admitted {
                            true
                        } else if batch.may_refresh && sibling_completion.source.is_some() {
                            batch.ready_generation = Self::ready_partial_generation(
                                sender.inbox().as_ref(),
                                previous,
                                &envelope,
                            )
                            .await;
                            batch.ready_generation.is_some()
                        } else {
                            false
                        }
                    }
                    _ => false,
                };
            if !batch.join_siblings && parent_run_id.is_none() {
                if let Some(router) = self.agent.activation_router() {
                    parent_run_id = router
                        .child_completion_successor_run(
                            &completion.parent_session_id,
                            ChildCompletionBoundary::ControlTransition,
                            None,
                        )
                        .await;
                }
            }
            if let Some(run_id) = parent_run_id.as_ref() {
                envelope.correlation_id = Some(format!("child_completion_after_run:{run_id}"));
            }
            if let Some(projection) = typed_result.as_mut() {
                if !bound_typed_child_delivery(
                    &mut envelope,
                    &mut presentation,
                    projection,
                    &sibling_completion,
                    remaining_children,
                ) {
                    tracing::warn!(%child_id, "typed terminal sibling wrapper exceeds budget; leaving wait armed");
                    return Err(BatchIssue::Defer);
                }
            }
            if previous_delivery.is_none() {
                let budget =
                    bamboo_storage::ChildOutcomeBudget::from_inbox(sender.inbox().as_ref());
                child_completion_recovery::bind_child_launch(
                    &mut envelope,
                    &sibling,
                    &sibling_completion,
                    budget.max_payload_bytes(),
                );
            }
            if let Some((previous, _)) = previous_delivery {
                envelope = previous;
            } else if let Err(error) = self
                .reuse_legacy_child_delivery(
                    &mut envelope,
                    &sibling_completion,
                    Some(wait),
                    result.as_deref(),
                )
                .await
            {
                tracing::warn!(%child_id, %error,
                    "cannot verify existing sibling delivery; leaving wait armed");
                return Err(BatchIssue::Defer);
            }
            let sample = child_result_sample(&sibling, typed_result.as_ref());
            batch
                .sibling_envelopes
                .push((child_id.clone(), envelope, sample));
        }

        Ok(())
    }
}

impl Siblings {
    pub(super) async fn admit(
        self,
        messenger: &SessionMessenger,
        outcomes: &mut Vec<SessionMessengerAdmission>,
    ) -> Result<(), observation::Defer> {
        for (child_id, envelope, sample) in self.sibling_envelopes {
            let admission = messenger
                .admit_child_outcome(envelope, sample)
                .await
                .map_err(|error| {
                    tracing::warn!(%child_id, %error,
                        "terminal sibling admission failed; leaving parent wait armed");
                    observation::Defer
                })?;
            messenger
                .prepare_message_activation(
                    &admission,
                    SessionActivationPolicy::RespectSpecificWait,
                )
                .await
                .map_err(|error| {
                    tracing::warn!(%child_id, %error,
                        "terminal sibling notification permission failed; leaving wait armed");
                    observation::Defer
                })?;
            outcomes.push(admission);
        }
        Ok(())
    }
}

// Preserve every notification permission while coalescing only the activation
// request. The first admitted outcome wins a tie at the highest generation.
pub(super) fn activation(
    outcomes: &[SessionMessengerAdmission],
) -> Option<&SessionMessengerAdmission> {
    outcomes.iter().reduce(|current, next| {
        if next.delivery.generation > current.delivery.generation {
            next
        } else {
            current
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn activation_keeps_first_at_highest_generation_without_reordering() {
        assert!(activation(&[]).is_none());
        let outcomes = [4, 7, 5, 7].map(|generation| SessionMessengerAdmission {
            envelope_id: format!("envelope-{generation}"),
            target_session_id: "parent".to_owned(),
            delivery: bamboo_domain::SessionInboxReceipt {
                id: SessionMessageId::new(),
                generation,
            },
        });
        assert_eq!(activation(&outcomes), Some(&outcomes[1]));
        assert_eq!(activation(&outcomes[..1]), Some(&outcomes[0]));
    }
}
