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
            return Err(Error::invalid("submission requires artifacts and evidence"));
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
            let (assignment, work) = snapshot.revise_attempt(assignment_id)?;
            work.state = WorkState::Submitted;
            work.current_submission = Some(id);
            work.active_assignment = None;
            work.touch(seq);
            assignment.state = AssignmentState::Submitted;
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
            .or_invalid("submission missing")?;
        Error::invalid_if(
            work.state != WorkState::Submitted
                || work.current_submission.as_deref() != Some(submission_id)
                || submission.work_id != work_id
                || submission.stale
                || !submission.matches_work_revision(work)
                || evidence.is_empty()
                || dependencies(snapshot, work)? != submission.dependency_inputs
                || !submission.effects_settled(),
            "acceptance requires current exact submission and evidence",
        )?;
        let source_assignment =
            crate::controls::matching_submission_assignment(snapshot, work, submission)
                .ok_or_else(|| {
                    Error::denied("acceptance Assignment differs from the exact Submission")
                })?;
        Error::block_if(
            !source_assignment.process_stopped,
            "acceptance awaits host-confirmed process stop for the exact Assignment",
        )?;
        crate::submission_verification::check_acceptance(work, submission)?;
        let work = snapshot.tickets.get_mut(work_id).expect("work");
        work.state = WorkState::Accepted;
        work.accepted_submission = Some(submission_id.to_owned());
        work.touch(snapshot.seq);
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
        Error::invalid_if(
            goal.kind != TicketKind::Goal
                || evidence.is_empty()
                || goal.state == WorkState::Cancelled
                || snapshot
                    .tickets
                    .values()
                    .any(|t| t.parent.as_deref() == Some(goal_id) && !completed.contains(&t.id)),
            "Goal requires its own evidence and accepted children",
        )?;
        let goal = snapshot.tickets.get_mut(goal_id).expect("goal");
        goal.state = WorkState::Accepted;
        goal.blocked = None;
        goal.touch(snapshot.seq);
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
            .or_invalid("work missing")?;
        if work.state != WorkState::Submitted
            || work.current_submission.as_deref() != Some(submission_id)
            || reason.is_empty()
        {
            return Err(Error::invalid("reject requires exact current submission"));
        }
        work.state = WorkState::Ready;
        work.current_submission = None;
        work.touch(snapshot.seq);
        Ok(())
    }
}
