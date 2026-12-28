use super::*;
use crate::event::Loaded;

impl App {
    fn question_request_is_current(&self, session_id: &str, epoch: u64) -> bool {
        epoch == self.answer_epoch && self.chat.session_id.as_deref() == Some(session_id)
    }
    pub(super) fn on_pending_question_checked(
        &mut self,
        session_id: String,
        epoch: u64,
        result: Loaded<PendingQuestion>,
    ) {
        if !self.question_request_is_current(&session_id, epoch) {
            return;
        }
        match result {
            Ok(pending) if pending.has_pending_question => {
                self.show_confirmed_pending_question(session_id, &pending);
            }
            Ok(_) => {
                self.notify(NoticeLevel::Info, "No pending question on the server");
            }
            Err(e) => {
                self.notify(
                    NoticeLevel::Error,
                    format!("Failed to check pending question: {e}"),
                );
            }
        }
    }

    pub(super) fn on_pending_question_reconciled(
        &mut self,
        session_id: String,
        epoch: u64,
        reconcile_epoch: u64,
        result: Loaded<PendingQuestion>,
    ) {
        if !self.question_request_is_current(&session_id, epoch)
            || reconcile_epoch != self.pending_reconcile_epoch
            || self
                .pending_question
                .as_ref()
                .is_some_and(|question| question.submitting)
        {
            return;
        }
        let missing_question = self.needs_loop_question_reconciliation();
        if let Some(watch) = self.chat.loop_watch.as_mut() {
            if watch.question_recovery != LoopQuestionRecovery::None {
                watch.question_recovery = if result.is_err() && missing_question {
                    LoopQuestionRecovery::Retry
                } else {
                    LoopQuestionRecovery::None
                };
                if watch.question_recovery == LoopQuestionRecovery::Retry {
                    return;
                }
            }
        }
        match result {
            Ok(pending) if pending.has_pending_question => {
                let incoming = self.question_from_pending(session_id, &pending);
                if let Some(existing) = self.pending_question.as_mut() {
                    if existing.identity() == incoming.identity()
                        || existing.can_hydrate_identity_from(&incoming)
                    {
                        existing.refresh_contract(incoming);
                        return;
                    }
                } else if let Some(dismissed) = self.dismissed_question.as_mut() {
                    if dismissed.identity() == incoming.identity()
                        || dismissed.can_hydrate_identity_from(&incoming)
                    {
                        dismissed.refresh_contract(incoming);
                        return;
                    }
                }

                self.stash_question_drafts();
                self.supersede_pending_answer();
                self.dismissed_question = None;
                self.status_message = format!(
                    "Question recovered after stream sync: {}",
                    incoming.question
                );
                self.pending_question = Some(incoming);
                self.chat.note_update();
            }
            Ok(_) => {
                if self.pending_question.as_ref().is_some_and(|question| {
                    matches!(question.kind, ActiveQuestionKind::ChildApproval(_))
                }) || self.dismissed_question.as_ref().is_some_and(|question| {
                    matches!(question.kind, ActiveQuestionKind::ChildApproval(_))
                }) {
                    // Parent `/respond/pending` is not authoritative
                    // for child approvals. The account snapshot owns
                    // this modal and queue.
                    return;
                }
                if let Some(question) = self.pending_question.as_mut() {
                    if question.identity_syncing {
                        question.identity_syncing = false;
                        question.error = Some(
                                    "The server did not expose an exact response identity; this question cannot be answered from the TUI yet"
                                        .to_string(),
                                );
                        self.status_message =
                            "Question identity unavailable — answer not sent".to_string();
                        return;
                    }
                }
                if self.pending_question.is_some() || self.dismissed_question.is_some() {
                    self.stash_question_drafts();
                    self.supersede_pending_answer();
                    self.pending_question = None;
                    self.dismissed_question = None;
                    self.status_message = "Pending question cleared after stream sync".to_string();
                    self.show_next_child_approval();
                }
            }
            Err(error) => self.notify(
                NoticeLevel::Error,
                format!("Failed to reconcile question after SSE connect: {error}"),
            ),
        }
    }

    pub(super) fn on_pending_question_refreshed(
        &mut self,
        session_id: String,
        epoch: u64,
        identity: QuestionIdentity,
        result: Loaded<PendingQuestion>,
    ) {
        if !self.question_request_is_current(&session_id, epoch)
            || self
                .pending_question
                .as_ref()
                .is_none_or(|question| question.identity() != identity)
        {
            return;
        }
        match result {
            Ok(pending) if pending.has_pending_question => {
                self.stash_question_drafts();
                self.supersede_pending_answer();
                let question = self.question_from_pending(session_id, &pending);
                self.pending_question = Some(question);
                self.status_message = "Question refreshed after rejected answer".to_string();
            }
            Ok(_) => {
                self.remove_question_drafts_for_identity(&identity);
                self.supersede_pending_answer();
                self.pending_question = None;
                self.dismissed_question = None;
                self.status_message = "Question was already answered".to_string();
                self.notify(
                    NoticeLevel::Info,
                    "The pending question no longer exists on the server",
                );
            }
            Err(error) => {
                if let Some(question) = self.pending_question.as_mut() {
                    question.submitting = false;
                    question.error = Some(format!("Could not refresh after rejection: {error}"));
                }
                self.notify(
                    NoticeLevel::Error,
                    format!("Failed to refresh pending question: {error}"),
                );
            }
        }
    }

    pub(super) fn on_answer_submitted(
        &mut self,
        epoch: u64,
        identity: QuestionIdentity,
        answer: String,
        result: Result<AnswerSubmissionOutcome, RespondFailure>,
    ) {
        // A late response for a question that has since been
        // superseded (new question arrived, session switched, run
        // finalized, modal reopened — every one of those bumps
        // `answer_epoch` via `supersede_pending_answer`) must be
        // discarded outright: applying it would clear or resume state
        // that belongs to a different question than the one this
        // answer was for.
        if epoch != self.answer_epoch
            || self
                .pending_question
                .as_ref()
                .is_none_or(|question| question.identity() != identity)
        {
            return;
        }
        let submitted_child = self.pending_question.as_ref().and_then(|question| {
            if let ActiveQuestionKind::ChildApproval(child) = &question.kind {
                Some(child.clone())
            } else {
                None
            }
        });
        self.answer_task.take();
        match result {
            Ok(outcome) => {
                let (resume_status, child_delivered) = match outcome {
                    AnswerSubmissionOutcome::Clarification { auto_resume_status } => {
                        (Some(auto_resume_status), false)
                    }
                    AnswerSubmissionOutcome::Permission(response) => {
                        (response.auto_resume_status, false)
                    }
                    AnswerSubmissionOutcome::ChildApproval => (None, true),
                };
                self.remove_question_drafts_for_identity(&identity);
                self.pending_question = None;
                if self
                    .dismissed_question
                    .as_ref()
                    .is_some_and(|question| question.identity() == identity)
                {
                    self.dismissed_question = None;
                }
                if child_delivered {
                    if let Some(child) = &submitted_child {
                        self.remove_child_approval_generation(
                            &child.parent_session_id,
                            &child.child_session_id,
                            child.child_attempt,
                            &child.request_id,
                            u64::MAX,
                        );
                    }
                    self.status_message = format!("{answer} — decision delivered");
                    self.chat.note_update();
                    self.show_next_child_approval();
                    if self.pending_question.is_none() && self.pending_child_approvals.is_empty() {
                        self.chat.run_status.resolve_wait();
                    }
                    if let Some(child) = submitted_child {
                        self.refresh_child_approvals(child.parent_session_id);
                    }
                    return;
                }
                let Some(status) = resume_status else {
                    // An idempotent replay can legitimately omit a
                    // successor status. Reload the authoritative
                    // session instead of guessing whether it is still
                    // running or completed.
                    self.status_message = format!("Answered: {answer} — reconciling session state");
                    if self.routing_background_session.is_some() {
                        // Do not turn a late background answer result
                        // into a foreground session switch. Mark this
                        // context stale; selecting it performs the
                        // authoritative history/summary refresh.
                        self.active_needs_history_refresh = true;
                        self.notify(
                            NoticeLevel::Info,
                            "Decision delivered; reopen to reconcile session state",
                        );
                    } else {
                        self.resume_session(identity.session_id.clone());
                    }
                    return;
                };
                // Only keep the spinner on if a run is actually
                // running: the server returns 200 even when it did
                // NOT resume (e.g. the session already `completed`),
                // so a blind `streaming = true` would spin forever.
                // Normally the original stream stays attached across
                // the question. If transport retries gave up while it
                // was open, a successful POST proves the server is
                // reachable again, so reattach before waiting for the
                // resumed run's events.
                if matches!(status.as_str(), "started" | "already_running") {
                    // Allocate the resumed turn before its first SSE
                    // event. ExecutionStarted may arrive later with a
                    // run id; changing the block id at that boundary
                    // would invalidate focus/expansion state.
                    self.chat.ensure_current_turn_id();
                    if !self.stream_is_ready() {
                        self.attach_stream(identity.session_id.clone());
                    }
                    if self.pending_answer_run_started {
                        self.chat.run_status.resolve_wait();
                    } else {
                        self.chat.run_status.resume_after_answer();
                    }
                    self.record_activity(
                        ActivityKind::Run,
                        NoticeLevel::Info,
                        "Answer accepted; run resumed",
                    );
                    self.status_message = format!("Answered: {answer} — resuming");
                    self.chat.streaming = true;
                } else {
                    self.chat
                        .run_status
                        .restore_summary(false, false, Some(status.as_str()));
                    self.finalize_streaming();
                    self.status_message = format!("Answered: {answer} ({status})");
                }
                self.show_next_child_approval();
            }
            Err(error) if error.should_refresh_question() => {
                let message = error.to_string();
                self.notify(
                    NoticeLevel::Warn,
                    format!("Answer rejected; refreshing question state: {message}"),
                );
                if let Some(child) = submitted_child {
                    if let Some(question) = self.pending_question.as_mut() {
                        question.submitting = false;
                        question.error = Some(format!(
                            "{message}; refreshing child approvals from the server..."
                        ));
                    }
                    self.refresh_child_approvals(child.parent_session_id);
                } else {
                    self.refresh_question_after_rejection(identity, message);
                }
            }
            Err(error) => {
                let message = error.to_string();
                // Transport/server failures do not prove the question
                // changed. Keep the modal open with input enabled so
                // the operator can retry the exact submission.
                if let Some(q) = self.pending_question.as_mut() {
                    q.submitting = false;
                    q.error = Some(message.clone());
                }
                self.notify(NoticeLevel::Error, format!("Answer rejected: {message}"));
            }
        }
    }
}
