use super::*;

impl Batch<'_> {
    pub(super) fn ask(
        &mut self,
        work_id: &str,
        temp_id: &str,
        prompt: &str,
        action: Option<&Action>,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let work_id = resolve(work_id, &self.ids);
        let work = ticket(snapshot, &work_id)?;
        if work.state == WorkState::Cancelled {
            return Err(Error::invalid("cancelled Work cannot ask"));
        }
        let assignment_id = if matches!(self.authority.principal, Principal::Worker { .. }) {
            let id = work
                .active_assignment
                .clone()
                .ok_or_else(|| Error::invalid("no active assignment"))?;
            let a = assignment(snapshot, &id)?;
            self.authority.worker(a)?;
            active_permit(snapshot, a)?;
            Some(id)
        } else {
            self.authority.supervisor()?;
            work.active_assignment.clone()
        };
        if prompt.trim().is_empty() {
            return Err(Error::invalid("empty request prompt"));
        }
        let kind = match action {
            Some(action) => RequestKind::Approval {
                action: action.clone(),
                fingerprint: content_hash(&canonical_bytes(action)?),
            },
            None => RequestKind::Question,
        };
        let id = allocate(temp_id, &mut self.ids)?;
        snapshot.requests.insert(
            id.clone(),
            PendingRequest {
                id,
                work_id,
                assignment_id,
                generation: work.generation,
                contract_revision: work.contract_revision,
                prompt_revision: 1,
                kind,
                prompt: prompt.to_owned(),
                status: RequestStatus::Open,
                answer: None,
                consumed_attempt: None,
                worker_packet_hash: None,
                updated_seq: snapshot.seq,
            },
        );
        Ok(())
    }

    pub(super) fn answer(
        &mut self,
        request_id: &str,
        prompt_revision: u64,
        answer: &str,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let seq = snapshot.seq;
        self.authority.user()?;
        validate_request(snapshot, request_id, prompt_revision)?;
        let request = snapshot.requests.get_mut(request_id).expect("request");
        if request.kind != RequestKind::Question {
            return Err(Error::invalid("question answer cannot approve an action"));
        }
        if answer.trim().is_empty() {
            return Err(Error::invalid("empty answer"));
        }
        request.answer = Some(answer.to_owned());
        request.status = RequestStatus::Answered;
        request.updated_seq = seq;
        let work_id = request.work_id.clone();
        let waiting = snapshot.assignments.values().any(|a| {
            a.work_id == work_id
                && a.awaiting_request.is_some()
                && a.process_stopped
                && a.generation == snapshot.tickets[&work_id].generation
                && a.contract_revision == snapshot.tickets[&work_id].contract_revision
        });
        let unanswered = has_open_request(snapshot, &work_id);
        let work = snapshot.tickets.get_mut(&work_id).expect("work");
        if waiting
            && !unanswered
            && work.state == WorkState::Blocked
            && !work.paused
            && work.active_assignment.is_none()
        {
            work.state = WorkState::Ready;
            work.blocked = None;
            touch(work, seq);
        }
        Ok(())
    }

    pub(super) fn yield_for_input(
        &mut self,
        assignment_id: &str,
        request_id: &str,
        packet_hash: &str,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let seq = snapshot.seq;
        let a = assignment(snapshot, assignment_id)?;
        self.authority.worker(a)?;
        active_permit(snapshot, a)?;
        let request_id = resolve(request_id, &self.ids);
        validate_request(snapshot, &request_id, 1)?;
        let r = &snapshot.requests[&request_id];
        if r.kind != RequestKind::Question
            || r.assignment_id.as_deref() != Some(assignment_id)
            || r.work_id != a.work_id
            || packet_hash.len() != 64
            || !packet_hash.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(Error::invalid("question yield binding mismatch"));
        }
        snapshot
            .requests
            .get_mut(&request_id)
            .expect("request")
            .worker_packet_hash = Some(packet_hash.to_owned());
        let a = snapshot
            .assignments
            .get_mut(assignment_id)
            .expect("assignment");
        a.awaiting_request = Some(request_id);
        a.state = AssignmentState::Blocked;
        a.touch(seq);
        let work = snapshot.tickets.get_mut(&a.work_id).expect("work");
        work.state = WorkState::Blocked;
        work.blocked = Some(BlockReason {
            reason: "awaiting a precise User answer and owned process stop".into(),
            resume_state: WorkState::Ready,
        });
        touch(work, seq);
        Ok(())
    }

    pub(super) fn decide_approval(
        &mut self,
        request_id: &str,
        prompt_revision: u64,
        fingerprint: &str,
        approve: bool,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.user()?;
        validate_request(snapshot, request_id, prompt_revision)?;
        let request = snapshot.requests.get_mut(request_id).expect("request");
        if !matches!(&request.kind, RequestKind::Approval { fingerprint: actual, .. } if actual == fingerprint)
        {
            return Err(Error::invalid("action fingerprint mismatch"));
        }
        request.status = if approve {
            RequestStatus::Approved
        } else {
            RequestStatus::Denied
        };
        request.updated_seq = snapshot.seq;
        Ok(())
    }

    pub(super) fn consume_approval(
        &mut self,
        request_id: &str,
        fingerprint: &str,
        attempt_id: &str,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let request = snapshot
            .requests
            .get(request_id)
            .ok_or_else(|| Error::invalid("request missing"))?;
        let a = assignment(
            snapshot,
            request
                .assignment_id
                .as_deref()
                .ok_or_else(|| Error::invalid("approval has no execution binding"))?,
        )?;
        self.authority.worker(a)?;
        active_permit(snapshot, a)?;
        if attempt_id.is_empty()
            || attempt_id.starts_with("worker-file/")
            || !matches!(&request.kind, RequestKind::Approval { fingerprint: actual, .. } if actual == fingerprint)
            || request.generation != a.generation
            || request.contract_revision != a.contract_revision
        {
            return Err(Error::invalid("approval binding mismatch"));
        }
        if request.status == RequestStatus::Consumed
            && request.consumed_attempt.as_deref() == Some(attempt_id)
        {
            return Ok(());
        }
        if request.status != RequestStatus::Approved {
            return Err(Error::invalid("action is not approved or already consumed"));
        }
        if a.effects.contains_key(attempt_id) {
            return Err(Error::invalid(
                "action attempt already belongs to another approval",
            ));
        }
        let assignment_id = a.id.clone();
        let request = snapshot.requests.get_mut(request_id).expect("request");
        request.status = RequestStatus::Consumed;
        request.consumed_attempt = Some(attempt_id.to_owned());
        request.updated_seq = snapshot.seq;
        snapshot
            .assignments
            .get_mut(&assignment_id)
            .expect("assignment")
            .effects
            .insert(
                attempt_id.to_owned(),
                Effect {
                    action_fingerprint: fingerprint.to_owned(),
                    state: EffectState::Planned,
                    provider_receipt: None,
                    artifact: None,
                    file_intent: None,
                },
            );
        Ok(())
    }

    pub(super) fn record_effect(
        &mut self,
        assignment_id: &str,
        attempt_id: &str,
        effect: &Effect,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let a = assignment(snapshot, assignment_id)?;
        self.authority.worker(a)?;
        active_permit(snapshot, a)?;
        let old = a
            .effects
            .get(attempt_id)
            .ok_or_else(|| Error::invalid("action attempt was not atomically authorized"))?;
        if attempt_id.starts_with("worker-file/")
            || old.artifact != effect.artifact
            || old.file_intent != effect.file_intent
        {
            return Err(Error::denied(
                "Host file receipts cannot be supplied by Worker",
            ));
        }
        if old.action_fingerprint != effect.action_fingerprint
            || !valid_effect_transition(old.state, effect.state)
            || (old.state == effect.state && old != effect)
        {
            return Err(Error::invalid("invalid effect transition"));
        }
        if effect.state == EffectState::Succeeded
            && effect.provider_receipt.as_deref().is_none_or(str::is_empty)
        {
            return Err(Error::invalid(
                "successful effect requires provider receipt",
            ));
        }
        let a = snapshot
            .assignments
            .get_mut(assignment_id)
            .expect("assignment");
        a.effects.insert(attempt_id.to_owned(), effect.clone());
        a.touch(snapshot.seq);
        Ok(())
    }

    pub(super) fn resolve_message(&mut self, resolution: &MessageResolution) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.supervisor()?;
        if resolution.ingress.is_some()
            || resolution.basis.is_some()
            || resolution.proposal.is_some()
            || resolution.proposal_hash.is_some()
        {
            return Err(Error::denied("canonical Human ingress needs its Host port"));
        }
        if let Some(previous) = snapshot.resolutions.get(&resolution.message_id) {
            if canonical_bytes(previous)? != canonical_bytes(resolution)? {
                return Err(Error::IdempotencyConflict);
            }
        } else {
            if snapshot
                .resolutions
                .values()
                .map(|r| r.ingress_seq)
                .max()
                .unwrap_or(0)
                + 1
                != resolution.ingress_seq
            {
                return Err(Error::invalid("ingress resolution out of sequence"));
            }
            snapshot
                .resolutions
                .insert(resolution.message_id.clone(), resolution.clone());
        }
        Ok(())
    }
}
