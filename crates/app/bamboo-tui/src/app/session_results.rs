use super::*;
use crate::api::{ChatStart, ChatSubmission};
use crate::event::Loaded;

impl App {
    fn queued_message_is_current(&self, session_id: &str, local_input: &str) -> bool {
        self.chat.session_id.as_deref() == Some(session_id)
            && self.chat.queued_chat_input.as_deref() == Some(local_input)
    }
    pub(super) fn on_queued_chat_question(
        &mut self,
        session_id: String,
        local_input: String,
        input: String,
        pending: &PendingQuestion,
    ) {
        if self.queued_message_is_current(&session_id, &local_input) {
            self.chat.late_chat_input = Some((local_input, Some(input)));
            self.show_confirmed_pending_question(session_id, pending);
        }
    }
    pub(super) fn on_queued_chat_reply(
        &mut self,
        session_id: &str,
        local_input: &str,
        result: Loaded<Vec<ChatMessage>>,
    ) {
        if !self.queued_message_is_current(session_id, local_input) {
            return;
        }
        self.chat.queued_chat_input = None;
        match result {
            Ok(rows) => {
                self.finish_parent_terminal("reply received".into());
                self.reconcile_turn_history(local_input, rows);
            }
            Err(error) => {
                self.end_queued_watch();
                self.notify(
                    NoticeLevel::Warn,
                    format!("Queued message accepted; reading its reply failed: {error}"),
                );
            }
        }
    }

    pub(super) fn on_session_deleted(
        &mut self,
        session_id: String,
        result: Loaded<()>,
        session_picker_epoch: Option<u64>,
    ) {
        if self.deleting_session_id.as_deref() == Some(session_id.as_str()) {
            self.deleting_session_id = None;
        }
        let succeeded = result.is_ok();
        if succeeded {
            self.session_view_order
                .retain(|existing| existing != &session_id);
            if let Some(mut deleted) = self.session_views.remove(&session_id) {
                deleted.abort_background_work();
            }
        }
        let deleted_active =
            succeeded && self.chat.session_id.as_deref() == Some(session_id.as_str());
        let deleted_opening =
            succeeded && self.opening_session_id.as_deref() == Some(session_id.as_str());
        if deleted_active {
            self.close_schedule_sessions();
            // Detach before another input event can be handled. This
            // preserves the deliberate model/Project/composer draft,
            // while removing every server-backed trace of the deleted
            // session from the Chat view. Preserve an unrelated newer
            // resume, but never let a queued resume of this deleted id
            // become authoritative again.
            let unrelated_opening = self
                .opening_session_id
                .take()
                .filter(|opening| opening != &session_id);
            let unrelated_opening_epoch = self.opening_session_epoch;
            let unrelated_opening_task = if unrelated_opening.is_some() {
                self.opening_session_task.take()
            } else {
                if let Some(task) = self.opening_session_task.take() {
                    task.abort();
                }
                None
            };
            let unrelated_schedule_session = self
                .opening_schedule_session
                .take()
                .filter(|_| unrelated_opening.is_some());
            self.replace_with_new_session(false);
            self.opening_session_id = unrelated_opening;
            self.opening_session_epoch = unrelated_opening_epoch;
            self.opening_session_task = unrelated_opening_task;
            self.opening_schedule_session = unrelated_schedule_session;
        } else if deleted_opening {
            self.cancel_opening_session();
        }
        match result {
            Ok(()) => self.notify(
                NoticeLevel::Info,
                if deleted_active {
                    "Session deleted — started a new session"
                } else {
                    "Session deleted"
                },
            ),
            Err(error) => self.notify(NoticeLevel::Error, format!("Delete failed: {error}")),
        }
        self.refresh_after_session_action(succeeded, session_picker_epoch);
    }

    pub(super) fn on_chat_started(&mut self, turn_id: String, r: Loaded<ChatStart>) {
        self.finish_chat_submission(&turn_id, r.is_ok());
        if !self.chat.streaming || self.chat.current_turn_id.as_deref() != Some(turn_id.as_str()) {
            return;
        }
        self.chat.awaiting_chat = false;
        match r {
            Ok(started) => {
                if self.chat.session_id.is_none() {
                    self.chat.project_id = started.project_id;
                }
                self.accept_chat_start(started.response);
            }
            Err(e) => {
                // The optimistic user turn already reserved a matching
                // assistant turn id. Preserve that turn with an explicit
                // terminal block: otherwise the next send clears the
                // scratch id and the failed start disappears from the
                // structured transcript.
                self.chat.current_terminal_status = Some(format!("failed to start: {e}"));
                self.chat
                    .run_status
                    .finish(RunPhase::Failed, format!("failed to start: {e}"));
                self.record_activity(
                    ActivityKind::Run,
                    NoticeLevel::Error,
                    format!("Run failed to start: {e}"),
                );
                self.finalize_streaming();
                self.notify(NoticeLevel::Error, format!("Error: {e}"));
            }
        }
    }

    pub(super) fn on_loop_chat_finished(
        &mut self,
        session_id: Option<String>,
        message: String,
        result: Loaded<ChatSubmission>,
    ) {
        let Some(submitted) = self.chat.pending_loop_composer.take() else {
            return;
        };
        if self.chat.session_id != session_id {
            return;
        }
        match result {
            Ok(reply) => {
                if let Some(acknowledgment) =
                    reply.loop_command.filter(|command| !command.should_execute)
                {
                    if session_id.as_deref() == Some(reply.response.session_id.as_str()) {
                        if submitted.still_matches(&self.chat) {
                            self.clear_chat_composer();
                        }
                        self.update_loop_watch(acknowledgment.record.as_ref());
                        self.notify(NoticeLevel::Info, acknowledgment.status_text());
                    } else {
                        self.notify(
                            NoticeLevel::Error,
                            "Loop response names a different session",
                        );
                    }
                } else if self.chat.streaming {
                    self.notify(NoticeLevel::Error, "The server did not acknowledge /loop");
                } else {
                    // Bamboo accepted spoken loop wording as a user turn.
                    if submitted.still_matches(&self.chat) {
                        self.clear_chat_composer();
                    }
                    self.begin_chat_turn(message, 0);
                    self.accept_chat_start(reply.response);
                }
            }
            Err(error) => self.notify(NoticeLevel::Error, error),
        }
    }

    pub(super) fn on_stop_finished(
        &mut self,
        session_id: String,
        turn_id: String,
        stream_epoch: u64,
        r: Loaded<()>,
    ) {
        if self.chat.session_id.as_deref() != Some(session_id.as_str())
            || self.sse_epoch != stream_epoch
            || !self.chat.streaming
            || self.chat.current_turn_id.as_deref() != Some(turn_id.as_str())
        {
            return;
        }
        // Finalize regardless of outcome: even if the stop request
        // failed (server down/unreachable), the operator must regain
        // control of the input instead of being stuck waiting for a
        // terminal SSE event that a dead server will never send.
        // If a Cancelled/Complete SSE won the race and already
        // finalized this turn, do not manufacture a second terminal-
        // only turn when the HTTP stop response arrives afterward.
        // `finalize_streaming` resets `status_message` to "Ready"
        // internally, so the outcome-specific message is set AFTER it
        // (same ordering the old synchronous `stop_streaming` used to
        // get "Stopped" to stick instead of being overwritten).
        self.chat.current_terminal_status = Some(match &r {
            Ok(()) => "stopped".to_string(),
            Err(error) => format!("stop failed: {error}"),
        });
        match &r {
            Ok(()) => self.chat.run_status.finish(RunPhase::Cancelled, "stopped"),
            Err(error) => self
                .chat
                .run_status
                .finish(RunPhase::Failed, format!("stop failed: {error}")),
        }
        self.record_activity(
            ActivityKind::Run,
            if r.is_ok() {
                NoticeLevel::Info
            } else {
                NoticeLevel::Error
            },
            self.chat
                .current_terminal_status
                .clone()
                .unwrap_or_else(|| "stopped".to_string()),
        );
        self.finalize_streaming();
        match r {
            Ok(()) => self.status_message = "Stopped".to_string(),
            Err(e) => self.notify(NoticeLevel::Error, format!("Stop failed: {e}")),
        }
    }

    pub(super) fn on_session_opened(
        &mut self,
        session_id: String,
        epoch: u64,
        result: Result<OpenedSession, String>,
    ) {
        if self.opening_session_id.as_deref() != Some(session_id.as_str())
            || self.opening_session_epoch != epoch
        {
            return;
        }
        let schedule_origin = self.opening_schedule_session.take();
        self.cancel_opening_session();
        if schedule_origin
            .as_ref()
            .is_some_and(|origin| !self.schedule_session_open_is_current(origin, &session_id))
        {
            return;
        }
        match result {
            Ok(opened) => {
                let latest_observation_epoch =
                    if self.chat.session_id.as_deref() == Some(session_id.as_str()) {
                        self.chat.latest_summary_observation_epoch
                    } else {
                        self.session_views
                            .get(&session_id)
                            .map(|context| context.chat.latest_summary_observation_epoch)
                            .unwrap_or(0)
                    };
                if latest_observation_epoch > epoch {
                    if schedule_origin.is_none() {
                        self.status_message =
                            "Session changed while loading — refreshing history".to_string();
                    }
                    self.resume_session_from(session_id, schedule_origin);
                    return;
                }
                if matches!(schedule_origin, Some(ScheduleSessionOpenOrigin::Run { .. })) {
                    self.schedule_runs = None;
                }
                let target_is_active = self.chat.session_id.as_deref() == Some(session_id.as_str());
                let target_context = if target_is_active {
                    None
                } else {
                    let context_id = self.allocate_context_id();
                    Some(
                        self.take_cached_session(&session_id)
                            .unwrap_or_else(|| SessionUiContext::blank(context_id)),
                    )
                };
                self.prepare_visible_session_switch();
                if let Some(target_context) = target_context {
                    self.park_active_context();
                    self.install_active_context(target_context);
                }

                // Reset every per-run scratch field `finalize_streaming`
                // would otherwise leave behind from whatever was open
                // before. The target context's composer, cursor, scroll,
                // and block expansion state deliberately survive an
                // authoritative refresh after an evicted subscription.
                let scroll_offset = self.chat.scroll_offset;
                let auto_scroll = self.chat.auto_scroll;
                let block_ui = std::mem::take(&mut self.chat.block_ui);
                let focused_block = self.chat.focused_block.take();
                self.stash_question_drafts();
                self.supersede_pending_answer();
                self.clear_child_approval_context();
                self.detach_stream();
                self.chat.session_id = Some(session_id.clone());
                self.chat.parent_session_id = opened.parent_session_id;
                self.chat.history_loaded = true;
                self.chat.observed_activity = None;
                self.chat.latest_summary_observation_epoch = epoch;
                self.chat.model = opened.model;
                self.chat.provider = opened.provider;
                self.chat.reasoning_effort = opened.reasoning_effort;
                self.chat.project_id = opened.project_id;
                self.chat.permission_mode = opened.permission_mode;
                self.chat.bypass_permissions = opened.bypass_permissions;
                self.chat.current_response.clear();
                self.chat.current_tool_calls.clear();
                self.chat.current_reasoning.clear();
                self.chat.sub_agents.clear();
                self.chat.reset_conversation_ui();
                self.chat.block_ui = block_ui;
                self.chat.focused_block = focused_block;
                self.chat.current_terminal_status = opened.last_run_status;
                self.chat.run_status.restore_summary(
                    opened.is_running,
                    opened.pending.is_some(),
                    self.chat.current_terminal_status.as_deref(),
                );
                self.chat.parent_terminal_pending =
                    !opened.is_running && opened.running_child_count > 0;
                self.chat.token_usage = None;
                self.chat.scroll_offset = scroll_offset;
                self.chat.streaming = false;
                self.stream_disconnected = false;
                self.pending_answer_run_started = false;
                self.pending_question = None;
                self.dismissed_question = None;
                self.active_needs_history_refresh = false;

                let shown = opened.messages.len();
                self.chat.messages = opened.messages;
                self.sync_conversation_block_ui();
                self.chat.auto_scroll = auto_scroll;
                self.chat.background_unread = 0;
                self.set_tab(Tab::Chat);
                self.status_message = "Session resumed".to_string();

                if opened.truncated {
                    self.notify(
                        NoticeLevel::Info,
                        format!(
                            "Showing last {shown} of {} messages",
                            opened.total_message_count
                        ),
                    );
                }

                // A persisted question is an idle pause, but answering
                // it resumes execution inside the respond handler
                // before that HTTP response returns. Subscribe now so
                // even an immediate resumed Token/Complete is observed.
                if opened.is_running || opened.running_child_count > 0 || opened.pending.is_some() {
                    self.chat.prepare_replay_reconciliation();
                    self.chat.current_turn_id = Some(format!("session:{session_id}:active"));
                    self.attach_stream(session_id.clone());
                    // History was sampled before this subscription was
                    // installed. Critical replay preserves terminal
                    // boundaries, but not every token, so a later
                    // revisit must close that finite attach gap.
                    self.active_needs_history_refresh = true;
                    self.chat.streaming = opened.is_running || opened.pending.is_some();
                    self.status_message = if opened.is_running {
                        "Reattached — streaming".to_string()
                    } else if opened.running_child_count > 0 {
                        "Reattached — child agents running".to_string()
                    } else {
                        "Reattached — waiting for answer".to_string()
                    };
                }

                if let Some(pending) = &opened.pending {
                    let question = self.question_from_pending(session_id.clone(), pending);
                    self.status_message =
                        format!("Question: {} (answer in the dialog)", question.question);
                    self.pending_question = Some(question);
                }
                self.refresh_task_plan_snapshot(session_id.clone());
                self.refresh_child_approvals(session_id);
                self.discover_active_loop();
            }
            Err(error) => match schedule_origin {
                Some(ScheduleSessionOpenOrigin::Run { .. }) => {
                    if let Some(pane) = self.schedule_runs.as_mut() {
                        pane.session_open_error = Some("Could not open this session");
                    }
                }
                Some(ScheduleSessionOpenOrigin::SessionList { .. }) => {
                    if let Some(pane) = self.schedule_sessions.as_mut() {
                        pane.session_open_error = Some("Could not open this session");
                    }
                }
                None => self.notify(
                    NoticeLevel::Error,
                    format!("Failed to open session: {error}"),
                ),
            },
        }
    }
}
