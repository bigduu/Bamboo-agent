//! Attach a stream or switch to a different session while retaining per-session work.
use super::*;

impl App {
    /// Open the SSE stream for `session_id`, wiring `sse_tx`/`sse_rx` so
    /// `poll_sse`/`run`'s select loop starts receiving events. Shared by a
    /// freshly submitted turn and reattaching to an already-running session on
    /// resume (`AppEvent::SessionOpened` with `is_running: true`). Successful
    /// retries also trigger an authoritative pending-question reconciliation,
    /// because that state is not part of the server's critical-event replay.
    /// Returns whether the connection was opened; on failure it has already
    /// `notify`'d.
    pub(super) fn attach_stream(&mut self, session_id: String) -> bool {
        // A background refresh cannot replace observation of a particular queued input.
        if self.chat.queued_chat_input.is_some() {
            return false;
        }
        self.detach_stream();
        let stream_epoch = self.sse_epoch;
        let (sse_tx, sse_rx) = mpsc::channel(SESSION_SSE_CHANNEL_CAPACITY);
        self.sse_tx = Some(sse_tx.clone());
        self.sse_rx = Some(sse_rx);
        self.stream_disconnected = true;
        self.chat.run_status.connection = ConnectionStatus::Connecting;
        let base_url = self.client.base_url.clone();
        match SseStream::start(&base_url, &session_id, stream_epoch, sse_tx) {
            Ok((task, ready)) => {
                self.sse_task = Some(task);
                self.sse_ready = Some(ready);
                self.active_needs_history_refresh = false;
                self.enforce_subscription_limit();
            }
            Err(error) => {
                self.chat.run_status.connection = ConnectionStatus::Offline;
                self.detach_stream();
                self.notify(NoticeLevel::Error, format!("SSE start failed: {error}"));
                return false;
            }
        }
        true
    }

    pub(super) fn stream_is_ready(&self) -> bool {
        self.sse_task
            .as_ref()
            .is_some_and(|task| !task.is_finished())
            && self.sse_ready.as_ref().is_some_and(|ready| *ready.borrow())
    }

    pub(super) fn detach_stream(&mut self) {
        self.sse_epoch = self.sse_epoch.wrapping_add(1);
        self.pending_reconcile_epoch = self.pending_reconcile_epoch.wrapping_add(1);
        if let Some(task) = self.sse_task.take() {
            task.abort();
        }
        self.sse_ready = None;
        self.sse_tx = None;
        self.sse_rx = None;
    }

    /// Resume a session fully off the event loop: fetch its history + summary
    /// (+ pending question, when the summary reports one), map the history
    /// into chat messages, and post a single `SessionOpened` event. Used both
    /// by `Enter` on the Sessions tab and by `--session-id` at startup so
    /// there's exactly one resume code path.
    pub(super) fn resume_session(&mut self, session_id: String) {
        self.resume_session_from(session_id, None);
    }

    pub(super) fn resume_session_from(
        &mut self,
        session_id: String,
        schedule_origin: Option<ScheduleSessionOpenOrigin>,
    ) {
        self.cancel_opening_session();
        let require_history_identity = matches!(
            &schedule_origin,
            Some(ScheduleSessionOpenOrigin::SessionList { .. })
        );
        let mismatch_error = match &schedule_origin {
            Some(ScheduleSessionOpenOrigin::Run { .. }) => {
                Some("session response did not match the selected run")
            }
            Some(ScheduleSessionOpenOrigin::SessionList { .. }) => {
                Some("session response did not match the selected session")
            }
            None => None,
        };
        let from_schedule = mismatch_error.is_some();
        if !from_schedule && self.activate_cached_session(&session_id) {
            return;
        }
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let summary_observation_epoch = self.next_summary_observation_epoch();
        self.opening_session_id = Some(session_id.clone());
        self.opening_session_epoch = summary_observation_epoch;
        let client = self.client.clone();
        if !from_schedule {
            self.status_message = "Resuming session...".to_string();
        }
        self.opening_schedule_session = schedule_origin;
        self.opening_session_task = Some(tokio::spawn(async move {
            // Bracket history with two summary reads. If completion or a
            // permission transition lands between them, retry so a terminal
            // summary can never be paired with a pre-terminal transcript.
            // A still-running stable snapshot attaches SSE below; its replayed
            // terminal boundary marks history stale for the next revisit.
            const MAX_CONSISTENCY_ATTEMPTS: usize = 3;
            let mut attempt = 0;
            let (history, summary) = loop {
                let before = match client.get_session(&session_id).await {
                    Ok(summary) => summary,
                    Err(error) => {
                        let _ = tx.send(AppEvent::SessionOpened {
                            session_id,
                            epoch: summary_observation_epoch,
                            result: Err(error.to_string()),
                        });
                        return;
                    }
                };
                let history = match client.get_history(&session_id).await {
                    Ok(history) => history,
                    Err(error) => {
                        let _ = tx.send(AppEvent::SessionOpened {
                            session_id,
                            epoch: summary_observation_epoch,
                            result: Err(error.to_string()),
                        });
                        return;
                    }
                };
                let after = match client.get_session(&session_id).await {
                    Ok(summary) => summary,
                    Err(error) => {
                        let _ = tx.send(AppEvent::SessionOpened {
                            session_id,
                            epoch: summary_observation_epoch,
                            result: Err(error.to_string()),
                        });
                        return;
                    }
                };
                if let Some(error) = mismatch_error.filter(|_| {
                    before.id != session_id
                        || after.id != session_id
                        || (history.session_id != session_id
                            && (require_history_identity || !history.session_id.is_empty()))
                }) {
                    let _ = tx.send(AppEvent::SessionOpened {
                        session_id,
                        epoch: summary_observation_epoch,
                        result: Err(error.to_string()),
                    });
                    return;
                }
                if same_history_snapshot(&before, &after) {
                    break (history, after);
                }
                attempt += 1;
                if attempt >= MAX_CONSISTENCY_ATTEMPTS {
                    let _ = tx.send(AppEvent::SessionOpened {
                        session_id,
                        epoch: summary_observation_epoch,
                        result: Err(
                            "session kept changing while history was loading; retry the open"
                                .to_string(),
                        ),
                    });
                    return;
                }
            };
            // Only fetch the pending question when the summary says there is
            // one. A detail-fetch failure is fatal to this open attempt: the
            // summary is authoritative that input must remain blocked, so
            // opening without the modal would silently expose an unusable
            // chat composer and lose the discoverable retry path.
            let pending = if summary.has_pending_question {
                match client.get_pending_question(&session_id).await {
                    Ok(pending) if pending.has_pending_question => Some(pending),
                    Ok(_) => {
                        let _ = tx.send(AppEvent::SessionOpened {
                            session_id,
                            epoch: summary_observation_epoch,
                            result: Err(
                                "pending-question state changed while loading; retry the open"
                                    .to_string(),
                            ),
                        });
                        return;
                    }
                    Err(error) => {
                        let _ = tx.send(AppEvent::SessionOpened {
                            session_id,
                            epoch: summary_observation_epoch,
                            result: Err(format!(
                                "session has a pending question, but its details could not be loaded: {error}"
                            )),
                        });
                        return;
                    }
                }
            } else {
                None
            };
            let provider = summary
                .model_ref
                .as_ref()
                .map(|model_ref| model_ref.provider.clone())
                .or_else(|| summary.provider.clone());
            let opened = OpenedSession {
                messages: map_history(history.messages),
                parent_session_id: summary.parent_session_id,
                model: summary.model,
                provider,
                reasoning_effort: summary.reasoning_effort,
                project_id: summary.project_id,
                permission_mode: if summary.permission_mode == SessionPermissionMode::Default
                    && summary.bypass_permissions
                {
                    SessionPermissionMode::Bypass
                } else {
                    summary.permission_mode
                },
                bypass_permissions: summary.bypass_permissions,
                is_running: summary.is_running,
                running_child_count: summary.running_child_count,
                last_run_status: summary.last_run_status,
                pending,
                truncated: history.truncated,
                total_message_count: history.total_message_count,
            };
            let _ = tx.send(AppEvent::SessionOpened {
                session_id,
                epoch: summary_observation_epoch,
                result: Ok(opened),
            });
        }));
    }

    /// `Ctrl+N`: park the exact current context and start a fresh session.
    /// The new composer inherits the selected model and Project membership;
    /// every per-session field remains attached to the parked context.
    pub(super) fn new_session(&mut self) {
        self.cancel_opening_session();
        self.replace_with_new_session(true);
    }

    pub(super) fn replace_with_new_session(&mut self, preserve_current: bool) {
        self.stash_question_drafts();
        let model = self.chat.model.clone();
        let provider = self.chat.provider.clone();
        let reasoning_effort = self.chat.reasoning_effort;
        let project_id = self.chat.project_id.clone();
        let expand_tools = self.chat.expand_tools;
        self.prepare_visible_session_switch();
        let context_id = self.allocate_context_id();
        let preserved_composer = if preserve_current {
            self.park_active_context();
            None
        } else {
            let mut discarded = self.take_active_context();
            let textarea = std::mem::take(&mut discarded.chat.textarea);
            let attachments = std::mem::take(&mut discarded.chat.composer_attachments);
            discarded.abort_background_work();
            Some((textarea, attachments))
        };
        self.install_active_context(SessionUiContext::blank(context_id));
        if let Some((textarea, attachments)) = preserved_composer {
            self.chat.textarea = textarea;
            self.chat.composer_attachments = attachments;
            apply_textarea_palette(&mut self.chat.textarea, self.theme);
        }
        self.chat.model = model;
        self.chat.provider = provider;
        self.chat.reasoning_effort = reasoning_effort;
        self.chat.project_id = project_id;
        self.chat.expand_tools = expand_tools;
        self.opening_session_id = None;
        self.set_tab(Tab::Chat);
        self.status_message = "New session".to_string();
    }

    /// `Ctrl+Q`: restore the last dismissed question if one is cached; else,
    /// if there's an active session, check the server off the event loop (the
    /// result comes back as `AppEvent::PendingQuestionChecked`).
    pub(super) fn reopen_pending_question(&mut self) {
        if let Some(q) = self.dismissed_question.take() {
            // Reopening counts as a new question context too: any answer
            // somehow still in flight for the pre-dismissal modal must not
            // land on the reopened one.
            self.supersede_pending_answer();
            self.pending_question = Some(q);
            self.status_message = "Question reopened".to_string();
            return;
        }
        let Some(session_id) = self.chat.session_id.clone() else {
            self.notify(NoticeLevel::Info, "No pending question to reopen");
            return;
        };
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        self.supersede_pending_answer();
        let epoch = self.answer_epoch;
        let client = self.client.clone();
        self.status_message = "Checking for a pending question...".to_string();
        tokio::spawn(async move {
            let r = client
                .get_pending_question(&session_id)
                .await
                .map_err(|e| e.to_string());
            let _ = tx.send(AppEvent::PendingQuestionChecked {
                session_id,
                epoch,
                result: r,
            });
        });
    }

    pub(super) fn reconcile_pending_question_after_stream_connect(&mut self, session_id: String) {
        if self.chat.session_id.as_deref() != Some(session_id.as_str()) {
            return;
        }
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        let epoch = self.answer_epoch;
        self.pending_reconcile_epoch = self.pending_reconcile_epoch.wrapping_add(1);
        let reconcile_epoch = self.pending_reconcile_epoch;
        let recover_loop_question = self
            .chat
            .loop_watch
            .as_mut()
            .filter(|watch| watch.attached_run.is_some())
            .is_some_and(|watch| {
                // A successful empty snapshot on connect does not cover a
                // permission request that arrives later on this same stream.
                watch.question_recovery = LoopQuestionRecovery::Requested;
                true
            });
        let client = self.client.clone();
        tokio::spawn(async move {
            let request = client.get_pending_question(&session_id);
            let result = if recover_loop_question {
                match tokio::time::timeout(BACKGROUND_STATUS_POLL_TIMEOUT, request).await {
                    Ok(result) => result.map_err(|error| error.to_string()),
                    Err(_) => Err("Session loop question timed out".to_string()),
                }
            } else {
                request.await.map_err(|error| error.to_string())
            };
            let _ = tx.send(AppEvent::PendingQuestionReconciled {
                session_id,
                epoch,
                reconcile_epoch,
                result,
            });
        });
    }
}
