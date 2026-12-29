//! Reconcile queued messages and the final parent turn with persisted history.
use super::*;

impl App {
    pub(super) fn finalize_streaming(&mut self) {
        self.chat.streaming = false;
        self.chat
            .current_terminal_status
            .get_or_insert_with(|| "completed".to_string());
        self.chat.note_update();
        self.flush_streaming_output();
        self.status_message = "Ready".to_string();
        self.detach_stream();
        self.stream_disconnected = false;
        self.pending_answer_run_started = false;
        // A run that ended (completed / cancelled / stopped) can no longer accept
        // an answer, so drop any open (or dismissed-but-cached) question modal
        // to avoid answering a dead session — and invalidate any answer POST
        // still in flight for it.
        self.retire_parent_question_context();
        self.chat.clear_replay_reconciliation();
    }

    pub(super) fn end_queued_watch(&mut self) {
        self.detach_stream();
        self.chat.queued_chat_input = None;
        self.chat.late_chat_input = None;
        self.chat.stop_requested_turn_id = None;
        self.chat.current_turn_id = None;
        self.chat.run_status.phase = RunPhase::Idle;
        self.chat.streaming = false;
        self.chat.note_update();
        self.status_message = "Stopped watching the queued message".into();
    }

    pub(super) fn queued_chat_history(&mut self) {
        let Some((local_input, Some(input))) = self.chat.late_chat_input.take() else {
            return;
        };
        let (Some(session_id), Some(tx)) = (self.chat.session_id.clone(), self.event_tx.clone())
        else {
            return;
        };
        self.detach_stream();
        self.chat.queued_chat_input = Some(local_input.clone());
        let client = self.client.clone();
        let context_id = self.chat.context_id;
        self.sse_task = Some(tokio::spawn(async move {
            let mut interval = Duration::from_millis(250);
            loop {
                let result = client
                    .turn_history(&session_id, Some(&input), "", true)
                    .await;
                match result {
                    Ok(messages)
                        if messages.iter().any(|m| {
                            m.role == "assistant"
                                && m.phase.as_deref() != Some("commentary")
                                && !m.content.trim().is_empty()
                                && m.tool_calls.as_ref().is_none_or(Vec::is_empty)
                        }) =>
                    {
                        let _ = tx.send(AppEvent::QueuedChatReply {
                            context_id,
                            session_id,
                            local_input,
                            result: Ok(crate::history::map_history(messages)),
                        });
                        return;
                    }
                    Ok(messages)
                        if messages.iter().any(|m| {
                            m.tool_calls.as_ref().is_some_and(|calls| !calls.is_empty())
                        }) =>
                    {
                        if let Ok(pending) = client.get_pending_question(&session_id).await {
                            let own_question = pending.tool_call_id.as_ref().is_some_and(|id| {
                                messages
                                    .iter()
                                    .flat_map(|m| m.tool_calls.iter().flatten())
                                    .any(|call| &call.id == id)
                            });
                            if pending.has_pending_question && own_question {
                                let _ = tx.send(AppEvent::QueuedChatQuestion {
                                    context_id,
                                    session_id,
                                    local_input,
                                    input,
                                    pending: Box::new(pending),
                                });
                                return;
                            }
                        }
                    }
                    Err(error)
                        if error.downcast_ref::<reqwest::Error>().is_some_and(|e| {
                            e.is_connect()
                                || e.is_timeout()
                                || e.status()
                                    .is_some_and(|s| s.is_server_error() || s.as_u16() == 429)
                        }) => {}
                    Err(error) => {
                        let _ = tx.send(AppEvent::QueuedChatReply {
                            context_id,
                            session_id,
                            local_input,
                            result: Err(error.to_string()),
                        });
                        return;
                    }
                    _ => {}
                }
                tokio::time::sleep(interval).await;
                interval = (interval * 2).min(Duration::from_secs(2));
            }
        }));
    }

    fn recover_late_chat(&mut self) {
        let Some((local_input, input)) = self.chat.late_chat_input.take() else {
            return;
        };
        let (Some(session_id), Some(tx)) = (self.chat.session_id.clone(), self.event_tx.clone())
        else {
            return;
        };
        let Some(user) = self.chat.messages.iter().find(|m| m.id == local_input) else {
            return;
        };
        let text = if input.is_none() {
            user.content.clone()
        } else {
            String::new()
        };
        let context_id = self.chat.context_id;
        let client = self.client.clone();
        tokio::spawn(async move {
            let mut rows = Vec::new();
            for attempt in 0..4 {
                if attempt > 0 {
                    tokio::time::sleep(Duration::from_millis(50 * attempt)).await;
                }
                match client
                    .turn_history(&session_id, input.as_deref(), &text, false)
                    .await
                {
                    Ok(history) => {
                        rows = crate::history::map_history(history);
                        if !rows.is_empty() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
            let _ = tx.send(AppEvent::ChatTurnHistory {
                context_id,
                session_id,
                local_input,
                rows,
            });
        });
    }

    pub(super) fn reconcile_turn_history(&mut self, local_input: &str, mut rows: Vec<ChatMessage>) {
        let Some(user) = self
            .chat
            .messages
            .iter()
            .position(|m| matches!(m.role, MessageRole::User) && m.id == local_input)
        else {
            return;
        };
        if rows.is_empty() {
            self.active_needs_history_refresh = true;
            return;
        }
        let start = user + 1;
        let end = self.chat.messages[start..]
            .iter()
            .position(|m| matches!(m.role, MessageRole::User))
            .map_or(self.chat.messages.len(), |offset| start + offset);
        let previous = &self.chat.messages[start..end];
        if let Some(last) = rows.last_mut() {
            last.terminal_status = previous
                .iter()
                .rev()
                .find_map(|m| m.terminal_status.clone());
            for child in previous.iter().flat_map(|m| &m.sub_agents) {
                if !last
                    .sub_agents
                    .iter()
                    .any(|old| old.child_session_id == child.child_session_id)
                {
                    last.sub_agents.push(child.clone());
                }
            }
        }
        self.chat.messages.splice(start..end, rows);
        self.chat.note_update();
    }

    pub(super) fn finish_parent_terminal(&mut self, status: String) {
        self.recover_late_chat();
        if !self.chat.run_status.phase.is_terminal() {
            let normalized = status.to_ascii_lowercase();
            let phase = if normalized.contains("error") || normalized.contains("fail") {
                RunPhase::Failed
            } else if normalized.contains("cancel") || normalized.contains("stop") {
                RunPhase::Cancelled
            } else {
                RunPhase::Completed
            };
            self.chat.run_status.finish(phase, status.clone());
        }
        self.chat.child_start_intents.clear();
        self.chat.current_execution_started = false;
        self.chat.current_terminal_status = Some(status);
        if !self.has_running_subagents() {
            self.finalize_streaming();
            return;
        }

        // The parent run is terminal and the composer must be usable now, but
        // the session stream deliberately remains open while background
        // children finish. Flush the parent round, retain replay identities,
        // and detach only after the last child lifecycle event (or when a new
        // turn supersedes this watcher).
        self.chat.parent_terminal_pending = true;
        self.chat.streaming = false;
        self.chat.note_update();
        self.flush_streaming_output();
        self.status_message = "Ready — background child agents still running".to_string();
        self.stream_disconnected = false;
        self.pending_answer_run_started = false;
        self.retire_parent_question_context();
    }

    pub(super) fn flush_streaming_output(&mut self) {
        self.chat.replay_tool_ids.extend(
            self.chat
                .current_tool_calls
                .iter()
                .filter(|tool| !tool.is_terminal())
                .map(|tool| tool.id.clone()),
        );
        self.chat.replay_child_ids.extend(
            self.chat
                .sub_agents
                .iter()
                .map(|child| child.child_session_id.clone()),
        );
        if !self.chat.current_response.is_empty()
            || !self.chat.current_tool_calls.is_empty()
            || !self.chat.current_reasoning.is_empty()
            || !self.chat.sub_agents.is_empty()
            || self.chat.current_terminal_status.is_some()
        {
            let id = self
                .chat
                .current_turn_id
                .take()
                .unwrap_or_else(|| self.chat.allocate_ui_id("assistant"));
            self.chat.messages.push(ChatMessage {
                id,
                role: MessageRole::Assistant,
                content: std::mem::take(&mut self.chat.current_response),
                tool_calls: std::mem::take(&mut self.chat.current_tool_calls),
                reasoning: if self.chat.current_reasoning.is_empty() {
                    None
                } else {
                    Some(std::mem::take(&mut self.chat.current_reasoning))
                },
                sub_agents: std::mem::take(&mut self.chat.sub_agents),
                image_count: 0,
                terminal_status: self.chat.current_terminal_status.take(),
            });
        }
        self.chat.current_turn_id = None;
    }

    /// Stop the current run WITHOUT blocking the event loop: the `stop` POST
    /// is spawned off the UI thread and its outcome comes back as
    /// `AppEvent::StopFinished` (handled in `handle_event`, which finalizes
    /// streaming either way). Previously this awaited `client.stop()` and
    /// `?`-propagated a network error — a dead server hit at the worst
    /// possible moment (pressing Ctrl+C to stop a run) tore down the whole
    /// TUI instead of just failing the stop.
    pub(super) fn stop_streaming(&mut self) {
        // Cancel a clarification answer before launching the stop request.
        // In particular this prevents a task blocked on SSE readiness from
        // waking later and POSTing into a session the operator already
        // stopped.
        self.supersede_pending_answer();
        if self.chat.queued_chat_input.is_some() {
            self.end_queued_watch();
            return;
        }
        if self.chat.awaiting_chat {
            self.chat.stop_requested_turn_id = self.chat.current_turn_id.clone();
            self.chat.run_status.mark_stopping();
            self.status_message = "Stopping...".to_string();
            return;
        }
        let Some(sid) = self.chat.session_id.clone() else {
            // Nothing to stop server-side; still clear local streaming state.
            self.chat.current_terminal_status = Some("stopped".to_string());
            self.chat.run_status.finish(RunPhase::Cancelled, "stopped");
            self.record_activity(ActivityKind::Run, NoticeLevel::Info, "Run stopped");
            self.finalize_streaming();
            self.status_message = "Stopped".to_string();
            return;
        };
        self.spawn_stop(sid, None);
    }

    pub(super) fn spawn_stop(&mut self, sid: String, run_id: Option<String>) {
        let Some(tx) = self.event_tx.clone() else {
            self.chat.current_terminal_status = Some("stopped locally".to_string());
            self.chat
                .run_status
                .finish(RunPhase::Cancelled, "stopped locally");
            self.record_activity(ActivityKind::Run, NoticeLevel::Info, "Run stopped locally");
            self.finalize_streaming();
            return;
        };
        self.chat.run_status.mark_stopping();
        self.record_activity(ActivityKind::Run, NoticeLevel::Warn, "Stopping run");
        self.status_message = "Stopping...".to_string();
        let client = self.client.clone();
        let stream_epoch = self.sse_epoch;
        let turn_id = self.chat.ensure_current_turn_id().to_owned();
        self.chat.stop_requested_turn_id = Some(turn_id.clone());
        tokio::spawn(async move {
            let r = client
                .stop(&sid, run_id.as_deref())
                .await
                .map_err(|e| e.to_string());
            let _ = tx.send(AppEvent::StopFinished {
                session_id: sid,
                turn_id,
                stream_epoch,
                result: r,
            });
        });
    }
}
