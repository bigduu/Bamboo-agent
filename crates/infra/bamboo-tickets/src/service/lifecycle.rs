use super::*;

impl Batch<'_> {
    pub(super) fn cancel(&mut self, work_id: &str) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let seq = snapshot.seq;
        self.authority.supervisor()?;
        let work = snapshot
            .tickets
            .get_mut(work_id)
            .ok_or_else(|| Error::invalid("work missing"))?;
        work.state = WorkState::Cancelled;
        work.paused = false;
        work.blocked = None;
        work.accepted_submission = None;
        touch(work, seq);
        if let Some(id) = &work.active_assignment {
            let a = snapshot.assignments.get_mut(id).expect("assignment");
            a.request_cancellation(seq);
        }
        invalidate_work(snapshot, work_id);
        Ok(())
    }

    pub(super) fn pause(&mut self, work_id: &str, reason: &str) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let seq = snapshot.seq;
        self.authority.supervisor()?;
        let old = ticket(snapshot, work_id)?;
        if old.kind != TicketKind::Work
            || reason.trim().is_empty()
            || !matches!(
                old.state,
                WorkState::Draft | WorkState::Ready | WorkState::Active | WorkState::Blocked
            )
        {
            return Err(Error::invalid(
                "pause requires unfinished Work and a reason",
            ));
        }
        if let Some(id) = old.active_assignment.clone() {
            let a = snapshot.assignments.get_mut(&id).expect("assignment");
            if !a.process_stopped {
                a.request_cancellation(seq);
            }
        }
        let work = snapshot.tickets.get_mut(work_id).expect("work");
        work.paused = true;
        work.state = WorkState::Blocked;
        work.blocked = Some(BlockReason {
            reason: reason.to_owned(),
            resume_state: WorkState::Ready,
        });
        touch(work, seq);
        invalidate_requests(snapshot, work_id);
        Ok(())
    }

    pub(super) fn confirm_stopped(
        &mut self,
        assignment_id: &str,
        effects_reconciled: bool,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let seq = snapshot.seq;
        self.authority.runtime()?;
        let a = assignment(snapshot, assignment_id)?;
        if !effects_reconciled || has_unresolved_effects(&a.effects) {
            return Err(Error::blocked("effects not reconciled"));
        }
        if !matches!(
            a.state,
            AssignmentState::Cancelling
                | AssignmentState::OutcomeUnknown
                | AssignmentState::Failed
                | AssignmentState::Submitted
        ) {
            return Err(Error::invalid(
                "stop confirmation requires terminal/cancelling/unknown attempt",
            ));
        }
        let a = snapshot
            .assignments
            .get_mut(assignment_id)
            .expect("assignment");
        a.process_stopped = true;
        if a.state != AssignmentState::Submitted {
            a.state = AssignmentState::Cancelled;
        }
        a.touch(seq);
        let work = snapshot.tickets.get_mut(&a.work_id).expect("work");
        if work.active_assignment.as_deref() == Some(assignment_id) {
            work.active_assignment = None;
            if work.state == WorkState::Blocked
                && !work.paused
                && work
                    .blocked
                    .as_ref()
                    .is_some_and(|b| b.resume_state == WorkState::Ready)
            {
                work.state = WorkState::Ready;
                work.blocked = None;
            }
            touch(work, seq);
        }
        Ok(())
    }

    pub(super) fn runtime_stopped(
        &mut self,
        assignment_id: &str,
        receipt: &RuntimeReceipt,
        completed: bool,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let seq = snapshot.seq;
        self.authority.runtime()?;
        let a = assignment(snapshot, assignment_id)?;
        if a.runtime.as_ref() != Some(receipt) {
            return Err(Error::denied("stop proof differs from Runtime receipt"));
        }
        let effects_unknown = has_unresolved_effects(&a.effects);
        let cancelled = ticket(snapshot, &a.work_id)?.state == WorkState::Cancelled;
        let waiting = a.awaiting_request.is_some();
        let unanswered = has_open_request(snapshot, &a.work_id);
        let updated = snapshot
            .assignments
            .get_mut(assignment_id)
            .expect("assignment");
        updated.process_stopped = true;
        updated.touch(seq);
        if effects_unknown {
            updated.state = AssignmentState::OutcomeUnknown;
        } else if cancelled {
            updated.state = AssignmentState::Cancelled;
        } else if waiting {
            updated.state = AssignmentState::Blocked;
        } else if !completed && updated.state != AssignmentState::Submitted {
            updated.state = AssignmentState::Failed;
        }
        let work = snapshot.tickets.get_mut(&updated.work_id).expect("work");
        // A late stopped run affects its own attempt only.
        if work.active_assignment.as_deref() != Some(assignment_id) {
            return Ok(());
        }
        if waiting
            && !effects_unknown
            && !cancelled
            && updated.generation == work.generation
            && updated.contract_revision == work.contract_revision
        {
            work.active_assignment = None;
            if !unanswered && !work.paused {
                work.state = WorkState::Ready;
                work.blocked = None;
            }
        } else if (cancelled || work.paused) && !effects_unknown {
            work.active_assignment = None;
        } else if effects_unknown || !completed {
            work.blocked = Some(BlockReason {
                reason: if effects_unknown {
                    "stopped process has unreconciled external effects"
                } else {
                    "Runtime stopped without a completed result"
                }
                .into(),
                resume_state: WorkState::Ready,
            });
            if !cancelled {
                work.state = WorkState::Blocked;
            }
        } else {
            return Ok(());
        }
        touch(work, seq);
        Ok(())
    }

    pub(super) fn reconcile_completed(
        &mut self,
        assignment_id: &str,
        receipt: &RuntimeReceipt,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let seq = snapshot.seq;
        self.authority.runtime()?;
        let a = assignment(snapshot, assignment_id)?;
        let work = ticket(snapshot, &a.work_id)?;
        if !a.process_stopped
            || a.runtime.as_ref() != Some(receipt)
            || has_unresolved_effects(&a.effects)
            || work.generation != a.generation
            || work.contract_revision != a.contract_revision
            || work.active_assignment.as_deref() != Some(assignment_id)
            || work.state == WorkState::Cancelled
            || dependencies(snapshot, work)? != a.dependency_inputs
            || !matches!(
                a.state,
                AssignmentState::OutcomeUnknown | AssignmentState::Running
            )
        {
            return Err(Error::invalid(
                "canonical completed attempt cannot be reconciled",
            ));
        }
        let a = snapshot
            .assignments
            .get_mut(assignment_id)
            .expect("assignment");
        a.authority_epoch = snapshot.authority_epoch;
        a.state = AssignmentState::Running;
        a.touch(seq);
        let work = snapshot.tickets.get_mut(&a.work_id).expect("work");
        work.state = WorkState::Active;
        work.blocked = None;
        touch(work, seq);
        Ok(())
    }

    pub(super) fn outcome_unknown(&mut self, assignment_id: &str, reason: &str) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let seq = snapshot.seq;
        self.authority.runtime()?;
        let a = snapshot
            .assignments
            .get_mut(assignment_id)
            .ok_or_else(|| Error::invalid("assignment missing"))?;
        a.state = AssignmentState::OutcomeUnknown;
        a.touch(seq);
        let work = snapshot.tickets.get_mut(&a.work_id).expect("work");
        if work.state != WorkState::Cancelled {
            work.blocked = Some(BlockReason {
                reason: reason.to_owned(),
                resume_state: work.state,
            });
            work.state = WorkState::Blocked;
            touch(work, seq);
        }
        Ok(())
    }

    pub(super) fn reopen(&mut self, work_id: &str) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.supervisor()?;
        let old = ticket(snapshot, work_id)?;
        if let Some(id) = &old.active_assignment {
            let a = assignment(snapshot, id)?;
            if !a.process_stopped || holds_resources(a) {
                return Err(Error::blocked(
                    "old execution or unreconciled effects still own resources",
                ));
            }
        }
        let work = snapshot
            .tickets
            .get_mut(work_id)
            .ok_or_else(|| Error::invalid("work missing"))?;
        work.active_assignment = None;
        work.paused = false;
        work.state = WorkState::Ready;
        work.blocked = None;
        work.accepted_submission = None;
        work.current_submission = None;
        touch(work, snapshot.seq);
        invalidate_work(snapshot, work_id);
        Ok(())
    }

    pub(super) fn archive(&mut self, ticket_id: &str, archived: bool) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.supervisor()?;
        let work = snapshot
            .tickets
            .get_mut(ticket_id)
            .ok_or_else(|| Error::invalid("ticket missing"))?;
        work.archived = archived;
        touch(work, snapshot.seq);
        Ok(())
    }
}
