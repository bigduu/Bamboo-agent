//! Read-side evidence before any parent transition. A missing owned
//! snapshot defers delivery. An unowned legacy ID may yield a neutral notice
//! without loading another session's messages.
use super::*;

pub(super) struct Defer;

pub(super) struct Progress<'a> {
    pub(super) complete: HashSet<&'a str>,
    pub(super) unfinished: Vec<&'a str>,
    pub(super) remaining: usize,
    pub(super) resume: bool,
}

pub(super) enum Observation {
    Untracked,
    Partial,
}

impl ChildCompletionCoordinator {
    // Registration and partial delivery must each validate through the same
    // physical writer. A lost comparison reloads the whole wait, while an I/O
    // failure leaves it intact for the next callback or recovery pass.
    pub(super) async fn confirm_parent(
        &self,
        parent: &Session,
        recovering: bool,
        stage: Observation,
    ) -> Result<bool, Defer> {
        let mut observed = parent.clone();
        match self
            .persistence
            .compare_exchange_child_wait_and_publish(parent, &mut observed, true, Arc::new(|_| {}))
            .await
        {
            Ok(true) if recovering && !can_replay_after_child_wait(&observed) => Err(Defer),
            Ok(current) => Ok(current),
            Err(error) => {
                match stage {
                    Observation::Untracked => tracing::warn!(parent_session_id=%parent.id, %error,
                        "child completion could not settle no-wait observation"),
                    Observation::Partial => tracing::warn!(parent_session_id=%parent.id, %error,
                        "partial Child delivery lost its parent authority; leaving staged outcome inert"),
                }
                Err(Defer)
            }
        }
    }

    pub(super) async fn wait_progress<'a>(
        &self,
        parent: &Session,
        completion: &'a ChildCompletion,
        active_wait: Option<&'a WaitingForChildrenState>,
        tracked_wait: bool,
        unavailable_siblings: &HashSet<String>,
    ) -> Progress<'a> {
        let mut complete = HashSet::new();
        let mut unfinished_targets = Vec::new();
        let Some(wait) = active_wait else {
            return Progress {
                complete,
                unfinished: unfinished_targets,
                remaining: 0,
                resume: false,
            };
        };
        if tracked_wait {
            complete.insert(completion.child_session_id.as_str());
        }
        for id in &wait.child_session_ids {
            if id == &completion.child_session_id || unavailable_siblings.contains(id) {
                continue;
            }
            // A later observation replaces an earlier one for a repeated ID.
            complete.remove(id.as_str());
            if let Ok(Some(child)) = self
                .storage
                .load_child_wait_session(parent, id, false)
                .await
            {
                if waited_child_matches_parent(&child, parent)
                    && child
                        .last_run_status()
                        .as_deref()
                        .is_some_and(is_terminal_child_status)
                    && UnconfirmedChildStop::observe(parent, &child).is_none()
                {
                    if repaired_child_requires_source(&child)
                        || (self.agent.session_messenger().is_none()
                            && child_requires_completion_source(&child))
                    {
                        let confirmed = self
                            .storage
                            .load_child_wait_session(parent, id, true)
                            .await
                            .ok()
                            .flatten();
                        let Some(full) = confirmed.as_ref() else {
                            continue;
                        };
                        if !self
                            .current_child_wait_source(full, parent, Some(wait))
                            .await
                            .is_some_and(|source| source.matches_parent(full, parent))
                        {
                            continue;
                        }
                    }
                    complete.insert(id.as_str());
                } else if tracked_wait
                    && unfinished_targets.len() < 8
                    && child.id == *id
                    && waited_child_matches_parent(&child, parent)
                    && bamboo_domain::validate_supervisor_target_id(id).is_ok()
                    && child
                        .last_run_status()
                        .as_deref()
                        .is_some_and(|s| !is_terminal_child_status(s))
                {
                    unfinished_targets.push(id.as_str());
                }
            }
        }

        let remaining = wait
            .child_session_ids
            .iter()
            .filter(|id| !complete.contains(id.as_str()))
            .count();
        let resume = tracked_wait
            && wait_policy_satisfied(
                wait.wait_for,
                &wait.child_session_ids,
                &complete,
                &completion.child_session_id,
                &completion.status,
            );
        Progress {
            complete,
            unfinished: unfinished_targets,
            remaining,
            resume,
        }
    }

    pub(super) async fn reported_child(
        &self,
        parent: &Session,
        completion: &ChildCompletion,
        active_wait: Option<&WaitingForChildrenState>,
        cancelled_child: Option<&ChildReplayObservation>,
        released_replay: Option<&mut ReleasedChildReplay>,
        tracked_wait: bool,
    ) -> Result<Option<Session>, Defer> {
        // READ-SIDE OWNERSHIP GUARD (issue #546): `SubAgent.wait` ids are
        // model-provided and unvalidated, and the watchdog unstrands a wait
        // over a FOREIGN/unknown id by publishing a synthetic completion
        // here. We must resume the parent (so it is not stranded) but MUST
        // NOT fold that foreign session's transcript into the parent — that
        // would be a cross-session disclosure primitive. Decide ownership
        // from the child's OWN parent linkage (control-plane only, no
        // messages loaded), and only load its full content when it is truly
        // this parent's child. An unowned id resumes with the neutral/error
        // message (`runtime_resume_message` falls back to `completion.error`
        // when no child content is supplied).
        let reported_control = match self
            .storage
            .load_child_wait_session(parent, &completion.child_session_id, false)
            .await
        {
            Ok(child) => child,
            Err(error) => {
                tracing::warn!(child_session_id = %completion.child_session_id, %error, "Child control plane unavailable; leaving wait armed");
                return Err(Defer);
            }
        };
        let reported_child_owned = reported_control.as_ref().is_some_and(|child| {
            completion_child_is_owned(
                &completion.parent_session_id,
                child.parent_session_id.as_deref(),
            )
        });
        if reported_control
            .as_ref()
            .is_some_and(|child| UnconfirmedChildStop::observe(parent, child).is_some())
        {
            return Err(Defer);
        }
        if completion.source.is_none()
            && reported_control
                .as_ref()
                .is_some_and(repaired_child_requires_source)
        {
            return Err(Defer);
        }

        // Load the completed child once, ONLY when owned. The guardian
        // branch inspects its subagent_type + final verdict; the generic
        // path folds its final assistant content into the hidden resume
        // message (avoiding an extra `SubAgent.get` round trip after resume).
        let loaded_child = if reported_child_owned {
            match self
                .storage
                .load_child_wait_session(parent, &completion.child_session_id, true)
                .await
            {
                Ok(Some(child)) => Some(child),
                Ok(None) => return Err(Defer),
                Err(error) => {
                    tracing::warn!(child_session_id = %completion.child_session_id, %error,
                        "owned Child snapshot unavailable; leaving wait armed");
                    return Err(Defer);
                }
            }
        } else {
            tracing::debug!(
                parent_session_id = %completion.parent_session_id,
                child_session_id = %completion.child_session_id,
                "completion child is not a child of this parent; resuming with a neutral \
                 message and NOT folding its content"
            );
            None
        };

        // A repeated cancel can race a relaunch or a replacement parent.
        // Recheck even a source-less legacy receipt under the resume lock.
        if let Some(expected) = cancelled_child {
            let Some(child) = loaded_child.as_ref() else {
                return Err(Defer);
            };
            if !waited_child_matches_parent(child, parent)
                || ChildReplayObservation::read(child, "cancelled") != *expected
            {
                return Err(Defer);
            }
        }
        if loaded_child
            .as_ref()
            .is_some_and(|child| UnconfirmedChildStop::observe(parent, child).is_some())
        {
            return Err(Defer);
        }

        if completion.source.is_none()
            && loaded_child.as_ref().is_some_and(|child| {
                if repaired_child_requires_source(child) {
                    return true;
                }
                if queued_child_launch_ended_before_run(child) {
                    return !waited_child_matches_parent(child, parent)
                        || child.last_run_status().as_deref() != Some(completion.status.as_str())
                        || child.last_run_error() != completion.error;
                }
                ChildCompletionSource::has_source_record(child)
                    && !ChildCompletionSource::from_committed_session(child).is_some_and(|source| {
                        source.matches_completion(completion)
                            && source.matches_parent(child, parent)
                    })
            })
        {
            return Err(Defer);
        }

        // An old committed callback cannot count a successor, stage another
        // outcome, or clear a newer wait. Source-less synthetic completions may
        // unblock recovery, but never borrow the latest transcript answer.
        if let Some(source) = completion.source.as_ref() {
            let Some(child) = loaded_child.as_ref() else {
                return Err(Defer);
            };
            if self
                .current_child_wait_source(child, parent, active_wait)
                .await
                .as_ref()
                != Some(source)
                || !source.matches_completion(completion)
                || !source.matches_parent(child, parent)
            {
                tracing::warn!(child_session_id = %completion.child_session_id,
                    "stale/unavailable committed child completion source; leaving wait armed");
                return Err(Defer);
            }
        }
        if let Some(disposition) = released_replay {
            let Some(child) = loaded_child.as_ref().filter(|child| {
                ordinary_child_replay_candidate(child)
                    && child.created_at >= parent.created_at
                    && child
                        .parent_created_at
                        .is_none_or(|birth| birth == parent.created_at)
            }) else {
                *disposition = ReleasedChildReplay::Settled;
                return Err(Defer);
            };
            match self.released_wait_evidence(parent, child, completion).await {
                Ok(ReleasedWaitEvidence::Confirmed) => {}
                Ok(ReleasedWaitEvidence::Absent) => {
                    *disposition = ReleasedChildReplay::Settled;
                    return Err(Defer);
                }
                Ok(ReleasedWaitEvidence::Pending) => return Err(Defer),
                Err(error) => {
                    tracing::warn!(parent_session_id = %parent.id, %error,
                        "short-circuit Child wait release not yet confirmed");
                    return Err(Defer);
                }
            }
        }
        // Workflow reads its own Child result. An untracked completion
        // must not schedule a separate conversation turn.
        let workflow_owned = loaded_child.as_ref().is_some_and(|child| {
            child
                .metadata
                .get(bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY)
                .is_some_and(|value| value == "true")
        });
        if !tracked_wait
            && (workflow_owned
                || crate::ticket_runtime::is_independent_ticket_child(
                    self.storage.as_ref(),
                    parent,
                    &completion.child_session_id,
                )
                .await)
        {
            return Err(Defer);
        }

        Ok(loaded_child)
    }
}

pub(super) fn apply_guardian(
    parent: &mut Session,
    completion: &ChildCompletion,
    child: &Session,
    child_final_response: Option<&str>,
    reviewed_round: u32,
) -> Option<Message> {
    if child.subagent_type().as_deref() != Some("guardian") {
        return None;
    }
    let mut guardian_state = read_guardian_state(parent)?;
    if guardian_state.guardian_child_id.as_deref() != Some(completion.child_session_id.as_str()) {
        // A *different* guardian is legitimately still in flight —
        // leave its Pending state intact and use the generic resume.
        tracing::warn!(
            parent_session_id = %completion.parent_session_id,
            child_session_id = %completion.child_session_id,
            expected = ?guardian_state.guardian_child_id,
            "guardian completion does not match recorded guardian_child_id; using generic resume"
        );
        return None;
    }
    if guardian_state.phase.is_reviewed() {
        // Replaying the same sealed completion must not mutate a
        // newer reasoning round or repeat the control transition.
        return guardian_state
            .last_verdict
            .as_ref()
            .map(|verdict| guardian_resume_message(completion, verdict));
    }
    // This IS the guardian we dispatched, so we MUST advance the
    // phase out of `Pending` — otherwise the next terminal gate's
    // `Pending => return None` would let the run complete unreviewed.
    // A reviewer that errored or produced unparseable output is
    // treated as a SYNTHETIC REJECT (never a silent pass), so the
    // budgeted re-review loop governs the outcome: fail-closed, but
    // still bounded by `max_reviews`.
    let verdict = child_final_response
        .and_then(|text| match parse_guardian_verdict(text) {
            Ok(verdict) => Some(verdict),
            Err(error) => {
                tracing::warn!(
                    child_session_id = %completion.child_session_id,
                    %error,
                    "guardian verdict unparseable; recording a synthetic reject"
                );
                None
            }
        })
        .unwrap_or_else(|| {
            GuardianVerdict::rejected(vec![
                "The guardian reviewer did not return a usable verdict (it errored or \
             emitted unparseable output); the work has NOT been independently \
             verified."
                    .to_string(),
            ])
        });
    let approved = verdict.approve;
    let message = guardian_resume_message(completion, &verdict);
    guardian_state.record_verdict(verdict, reviewed_round);
    write_guardian_state(parent, guardian_state);
    tracing::info!(
        parent_session_id = %completion.parent_session_id,
        child_session_id = %completion.child_session_id,
        approved,
        "guardian verdict recorded; resuming parent"
    );
    Some(message)
}
