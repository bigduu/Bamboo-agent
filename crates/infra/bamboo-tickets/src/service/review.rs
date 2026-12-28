use super::*;

impl Batch<'_> {
    pub(super) fn submit(
        &mut self,
        assignment_id: &str,
        temp_id: &str,
        artifacts: &[Artifact],
        evidence: &[String],
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let seq = snapshot.seq;
        let a = assignment(snapshot, assignment_id)?;
        self.authority.worker(a)?;
        if evidence.is_empty() || artifacts.is_empty() {
            return Err(invalid("submission requires artifacts and evidence"));
        }
        for artifact in artifacts {
            validate_artifact(artifact)?;
        }
        let work = ticket(snapshot, &a.work_id)?;
        let stale = current_attempt(snapshot, a).is_err()
            || work.state == WorkState::Blocked
            || dependencies(snapshot, work).ok().as_ref() != Some(&a.dependency_inputs);
        let artifact_verification = (!stale)
            .then(|| crate::submission_verification::pending(work))
            .flatten();
        let id = allocate(temp_id, &mut self.ids)?;
        let submission = Submission {
            id: id.clone(),
            work_id: a.work_id.clone(),
            assignment_id: a.id.clone(),
            generation: a.generation,
            contract_revision: a.contract_revision,
            runtime: a.runtime.clone().expect("verified Runtime"),
            dependency_inputs: a.dependency_inputs.clone(),
            artifacts: artifacts.to_vec(),
            artifact_verification,
            evidence: evidence.to_vec(),
            effects: a.effects.clone(),
            stale,
            updated_seq: seq,
        };
        let work_id = a.work_id.clone();
        snapshot.submissions.insert(id.clone(), submission);
        if !stale {
            let work = snapshot.tickets.get_mut(&work_id).expect("work");
            work.state = WorkState::Submitted;
            work.current_submission = Some(id);
            work.active_assignment = None;
            touch(work, seq);
            let assignment = snapshot
                .assignments
                .get_mut(assignment_id)
                .expect("assignment");
            assignment.state = AssignmentState::Submitted;
            assignment.touch(seq);
            invalidate_requests(snapshot, &work_id);
        }
        Ok(())
    }

    pub(super) fn accept(
        &mut self,
        work_id: &str,
        submission_id: &str,
        evidence: &[String],
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.supervisor()?;
        let work = ticket(snapshot, work_id)?;
        if work.contract.user_acceptance_required {
            self.authority.user()?;
        }
        let submission = snapshot
            .submissions
            .get(submission_id)
            .ok_or_else(|| invalid("submission missing"))?;
        if work.state != WorkState::Submitted
            || work.current_submission.as_deref() != Some(submission_id)
            || submission.work_id != work_id
            || submission.stale
            || submission.generation != work.generation
            || submission.contract_revision != work.contract_revision
            || evidence.is_empty()
            || dependencies(snapshot, work)? != submission.dependency_inputs
            || has_unresolved_effects(&submission.effects)
        {
            return Err(invalid(
                "acceptance requires current exact submission and evidence",
            ));
        }
        let source_assignment =
            crate::controls::matching_submission_assignment(snapshot, work, submission)
                .ok_or_else(|| {
                    Error::ScopeDenied(
                        "acceptance Assignment differs from the exact Submission".into(),
                    )
                })?;
        if !source_assignment.process_stopped {
            return Err(Error::ResourceBlocked(
                "acceptance awaits host-confirmed process stop for the exact Assignment".into(),
            ));
        }
        crate::submission_verification::check_acceptance(work, submission)?;
        let work = snapshot.tickets.get_mut(work_id).expect("work");
        work.state = WorkState::Accepted;
        work.accepted_submission = Some(submission_id.to_owned());
        touch(work, snapshot.seq);
        Ok(())
    }

    pub(super) fn accept_goal(&mut self, goal_id: &str, evidence: &[String]) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.supervisor()?;
        let goal = ticket(snapshot, goal_id)?;
        if goal.contract.user_acceptance_required {
            self.authority.user()?;
        }
        let completed = snapshot.completed_objectives();
        if goal.kind != TicketKind::Goal
            || evidence.is_empty()
            || goal.state == WorkState::Cancelled
            || snapshot
                .tickets
                .values()
                .any(|t| t.parent.as_deref() == Some(goal_id) && !completed.contains(&t.id))
        {
            return Err(invalid(
                "Goal requires its own evidence and accepted children",
            ));
        }
        let goal = snapshot.tickets.get_mut(goal_id).expect("goal");
        goal.state = WorkState::Accepted;
        goal.blocked = None;
        touch(goal, snapshot.seq);
        Ok(())
    }

    pub(super) fn reject(
        &mut self,
        work_id: &str,
        submission_id: &str,
        reason: &str,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.supervisor()?;
        let work = snapshot
            .tickets
            .get_mut(work_id)
            .ok_or_else(|| invalid("work missing"))?;
        if work.state != WorkState::Submitted
            || work.current_submission.as_deref() != Some(submission_id)
            || reason.is_empty()
        {
            return Err(invalid("reject requires exact current submission"));
        }
        work.state = WorkState::Ready;
        work.current_submission = None;
        touch(work, snapshot.seq);
        Ok(())
    }
}
