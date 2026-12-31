//! Question identity, draft ownership and asynchronous answer submission.
use super::*;

impl App {
    pub(super) fn stash_question_drafts(&mut self) {
        let drafts = [
            self.pending_question.as_ref(),
            self.dismissed_question.as_ref(),
        ]
        .into_iter()
        .flatten()
        .filter(|question| question.allow_custom)
        .map(|question| (question.draft_key(), question.draft().to_string()))
        .collect::<Vec<_>>();
        for (key, draft) in drafts {
            self.store_question_draft(key, draft);
        }
    }

    pub(super) fn store_question_draft(&mut self, key: QuestionDraftKey, draft: String) {
        self.question_draft_order
            .retain(|existing| existing != &key);
        if draft.is_empty() {
            self.question_drafts.remove(&key);
            return;
        }

        self.question_drafts.insert(key.clone(), draft);
        self.question_draft_order.push_back(key);
        while self.question_draft_order.len() > MAX_QUESTION_DRAFTS {
            if let Some(oldest) = self.question_draft_order.pop_front() {
                self.question_drafts.remove(&oldest);
            }
        }
    }

    fn take_question_draft(&mut self, key: &QuestionDraftKey) -> Option<String> {
        let draft = self.question_drafts.remove(key);
        if draft.is_some() {
            self.question_draft_order.retain(|existing| existing != key);
        }
        draft
    }

    pub(super) fn remove_question_drafts_for_identity(&mut self, identity: &QuestionIdentity) {
        self.question_drafts
            .retain(|key, _| &key.identity != identity);
        self.question_draft_order
            .retain(|key| &key.identity != identity);
    }

    pub(super) fn show_confirmed_pending_question(
        &mut self,
        session_id: String,
        pending: &PendingQuestion,
    ) {
        self.chat.queued_chat_input = None;
        self.stash_question_drafts();
        self.supersede_pending_answer();
        self.pending_question = Some(self.question_from_pending(session_id.clone(), pending));
        self.chat.note_update();
        // An answer can start the successor before its HTTP response returns.
        self.attach_stream(session_id);
        self.chat.streaming = true;
        self.chat.run_status.restore_summary(false, true, None);
        self.status_message = "Question reopened".to_string();
    }

    pub(super) fn question_from_pending(
        &mut self,
        session_id: String,
        pending: &PendingQuestion,
    ) -> ActiveQuestion {
        let exact_key = QuestionDraftKey::new(
            session_id.clone(),
            pending.tool_call_id.clone(),
            pending.question.clone(),
            pending.options.clone().unwrap_or_default(),
            pending.allow_custom,
        );
        let draft = if pending.allow_custom {
            self.take_question_draft(&exact_key).or_else(|| {
                pending.tool_call_id.as_ref()?;
                let legacy_key = QuestionDraftKey::new(
                    session_id.clone(),
                    None,
                    pending.question.clone(),
                    pending.options.clone().unwrap_or_default(),
                    pending.allow_custom,
                );
                self.take_question_draft(&legacy_key)
            })
        } else {
            None
        }
        .unwrap_or_default();
        let ui_id = self.chat.allocate_ui_id("question");
        ActiveQuestion::from_pending(ui_id, session_id, pending, draft)
    }

    /// Invalidate any in-flight answer POST by bumping `answer_epoch`. Called
    /// from every site that changes the pending-question context (a new
    /// question arriving, a session switch/resume, the run finalizing, the
    /// modal being dismissed or reopened) so that a late
    /// `AppEvent::AnswerSubmitted` carrying an older epoch is discarded in
    /// `handle_event` instead of applied to a question it doesn't belong to.
    pub(super) fn supersede_pending_answer(&mut self) {
        if let Some(task) = self.answer_task.take() {
            task.abort();
        }
        self.answer_epoch = self.answer_epoch.wrapping_add(1);
        self.pending_answer_run_started = false;
    }

    /// Submit an answer to the agent's pending question WITHOUT blocking the
    /// event loop: the `respond` POST is spawned off the UI thread (this used
    /// to be awaited inline inside `handle_event`, freezing every redraw/key/
    /// SSE drain until the server replied) and its outcome comes back as
    /// `AppEvent::AnswerSubmitted`. Until then the modal stays open in a
    /// "Submitting answer…" state with input disabled.
    pub(super) fn submit_question(&mut self, submission: QuestionSubmission) {
        let Some(identity) = self.pending_question.as_ref().map(ActiveQuestion::identity) else {
            return;
        };
        if self.chat.session_id.as_deref() != Some(identity.session_id.as_str()) {
            self.notify(
                NoticeLevel::Warn,
                "Question belongs to a different session; reopen that session before answering",
            );
            return;
        }
        if self
            .pending_question
            .as_ref()
            .is_some_and(|question| question.identity_syncing)
        {
            let child_parent = self.pending_question.as_ref().and_then(|question| {
                if let ActiveQuestionKind::ChildApproval(child) = &question.kind {
                    Some(child.parent_session_id.clone())
                } else {
                    None
                }
            });
            if let Some(question) = self.pending_question.as_mut() {
                question.error = Some(
                    "Waiting for the server's exact question identity; answer not sent".to_string(),
                );
            }
            self.status_message = "Synchronizing question identity...".to_string();
            if let Some(parent_session_id) = child_parent {
                self.refresh_child_approvals(parent_session_id);
            } else {
                self.reconcile_pending_question_after_stream_connect(identity.session_id);
            }
            return;
        }
        if identity.tool_call_id.is_none() {
            if let Some(question) = self.pending_question.as_mut() {
                question.identity_syncing = true;
                question.error = Some(
                    "Waiting for the server's exact question identity; answer not sent".to_string(),
                );
            }
            self.status_message = "Synchronizing question identity...".to_string();
            self.reconcile_pending_question_after_stream_connect(identity.session_id);
            return;
        }
        // The old pause activation can have queued its terminal Complete while
        // its SSE task/readiness flag still looks live. Reusing that generation
        // creates a gap: the server closes it at Complete and a fast successor
        // run can finish before the UI processes Complete and reconnects.
        // Always install and await a fresh subscriber generation before POSTing
        // the answer; attaching also discards any queued terminal from the old
        // pause stream.
        if !self.attach_stream(identity.session_id.clone()) {
            if let Some(question) = self.pending_question.as_mut() {
                question.error = Some("Could not attach the event stream; answer not sent".into());
            }
            return;
        }
        let Some(mut sse_ready) = self.sse_ready.clone() else {
            if let Some(question) = self.pending_question.as_mut() {
                question.error = Some("Event stream is unavailable; answer not sent".into());
            }
            return;
        };
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let Some(q) = self.pending_question.as_mut() else {
            return;
        };
        if q.submitting {
            // Belt-and-braces double-submit guard: `handle_question_key`
            // already swallows every key while in flight.
            return;
        }
        q.submitting = true;
        q.error = None;
        self.pending_answer_run_started = false;

        // Claim a fresh epoch for this submission; the spawned task carries a
        // copy so the handler can tell whether the response still belongs to
        // the current question when it lands.
        self.supersede_pending_answer();
        let epoch = self.answer_epoch;
        let answer = submission.label();
        self.status_message = format!("Submitting answer: {answer}…");

        let client = self.client.clone();
        let session_id = identity.session_id.clone();
        let expected_tool_call_id = identity.tool_call_id.clone();
        let submitted_identity = identity.clone();
        self.answer_task = Some(tokio::spawn(async move {
            let stream_ready = if *sse_ready.borrow() {
                Ok(())
            } else {
                tokio::time::timeout(
                    std::time::Duration::from_secs(15),
                    sse_ready.wait_for(|ready| *ready),
                )
                .await
                .map_err(|_| "timed out waiting for the event stream".to_string())
                .and_then(|result| {
                    result
                        .map(|_| ())
                        .map_err(|_| "event stream closed before subscribing".to_string())
                })
            };
            let result = match stream_ready {
                Ok(()) => match submission {
                    QuestionSubmission::Clarification(answer) => client
                        .respond(&session_id, &answer, expected_tool_call_id.as_deref())
                        .await
                        .map(
                            |auto_resume_status| AnswerSubmissionOutcome::Clarification {
                                auto_resume_status,
                            },
                        ),
                    QuestionSubmission::Permission(decision) => client
                        .submit_permission_decision(&session_id, &decision)
                        .await
                        .map(AnswerSubmissionOutcome::Permission),
                    QuestionSubmission::ChildApproval {
                        parent_session_id,
                        child_session_id,
                        child_attempt,
                        request_id,
                        expected_version,
                        approved,
                    } => client
                        .submit_child_approval(
                            &child_session_id,
                            &ChildApprovalDecision {
                                parent_session_id,
                                child_attempt,
                                request_id,
                                expected_version,
                                approved,
                            },
                        )
                        .await
                        .map(|_| AnswerSubmissionOutcome::ChildApproval),
                },
                Err(message) => Err(RespondFailure::unavailable(format!(
                    "Answer not sent: {message}"
                ))),
            };
            let _ = tx.send(AppEvent::AnswerSubmitted {
                epoch,
                identity: submitted_identity,
                answer,
                result,
            });
        }));
    }

    pub(super) fn refresh_question_after_rejection(
        &mut self,
        identity: QuestionIdentity,
        error: String,
    ) {
        let Some(tx) = self.event_tx.clone() else {
            if let Some(question) = self.pending_question.as_mut() {
                question.submitting = false;
                question.error = Some(error);
            }
            return;
        };
        if let Some(question) = self.pending_question.as_mut() {
            // Keep input disabled until the authoritative pending state is
            // known; retrying during reconciliation could repeat the same
            // stale submission.
            question.error = Some(format!("{error}; refreshing from server..."));
        }
        self.supersede_pending_answer();
        let epoch = self.answer_epoch;
        let session_id = identity.session_id.clone();
        let client = self.client.clone();
        tokio::spawn(async move {
            let result = client
                .get_pending_question(&session_id)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::PendingQuestionRefreshed {
                session_id,
                epoch,
                identity,
                result,
            });
        });
    }
}
