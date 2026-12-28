//! Route owned completions and stream frames without switching the visible session.
use super::*;

struct Foreground {
    context: SessionUiContext,
    status: String,
    connected: bool,
}

impl App {
    // Keep all fields in one mapping for both directions. In particular, a
    // frame arriving for another session does not need a blank chat or editor.
    fn replace_active_context(&mut self, next: SessionUiContext) -> SessionUiContext {
        use std::mem::replace;
        SessionUiContext {
            chat: replace(&mut self.chat, next.chat),
            pending_question: replace(&mut self.pending_question, next.pending_question),
            dismissed_question: replace(&mut self.dismissed_question, next.dismissed_question),
            answer_epoch: replace(&mut self.answer_epoch, next.answer_epoch),
            answer_task: replace(&mut self.answer_task, next.answer_task),
            pending_child_approvals: replace(
                &mut self.pending_child_approvals,
                next.pending_child_approvals,
            ),
            child_approval_snapshot_epoch: replace(
                &mut self.child_approval_snapshot_epoch,
                next.child_approval_snapshot_epoch,
            ),
            child_approval_revision: replace(
                &mut self.child_approval_revision,
                next.child_approval_revision,
            ),
            sse_tx: replace(&mut self.sse_tx, next.sse_tx),
            sse_rx: replace(&mut self.sse_rx, next.sse_rx),
            sse_task: replace(&mut self.sse_task, next.sse_task),
            sse_epoch: replace(&mut self.sse_epoch, next.sse_epoch),
            pending_reconcile_epoch: replace(
                &mut self.pending_reconcile_epoch,
                next.pending_reconcile_epoch,
            ),
            sse_ready: replace(&mut self.sse_ready, next.sse_ready),
            stream_disconnected: replace(&mut self.stream_disconnected, next.stream_disconnected),
            pending_answer_run_started: replace(
                &mut self.pending_answer_run_started,
                next.pending_answer_run_started,
            ),
            needs_history_refresh: replace(
                &mut self.active_needs_history_refresh,
                next.needs_history_refresh,
            ),
        }
    }

    pub(super) fn take_active_context(&mut self) -> SessionUiContext {
        self.replace_active_context(SessionUiContext::blank(0))
    }

    pub(super) fn install_active_context(
        &mut self,
        mut context: SessionUiContext,
    ) -> SessionUiContext {
        apply_textarea_palette(&mut context.chat.textarea, self.theme);
        self.replace_active_context(context)
    }

    fn enter_background(&mut self, background: SessionUiContext, key: String) -> Foreground {
        let foreground = Foreground {
            status: self.status_message.clone(),
            connected: self.connected,
            context: self.install_active_context(background),
        };
        self.routing_background_session = Some(key);
        foreground
    }

    fn restore_foreground(&mut self, foreground: Foreground) {
        self.routing_background_session = None;
        let background = self.install_active_context(foreground.context);
        self.status_message = foreground.status;
        self.connected = foreground.connected;
        self.cache_context(background);
    }

    /// A session-scoped event with no remaining context must be ignored.
    /// Ordinary input and global completions belong to the visible context.
    fn event_context_target(&self, event: &AppEvent) -> Option<u64> {
        match event {
            AppEvent::ClipboardRead { context_id, .. }
            | AppEvent::ChatStarted { context_id, .. }
            | AppEvent::ChatTurnHistory { context_id, .. }
            | AppEvent::QueuedChatReply { context_id, .. }
            | AppEvent::QueuedChatQuestion { context_id, .. }
            | AppEvent::LoopChatFinished { context_id, .. }
            | AppEvent::SessionLoopDiscovered { context_id, .. }
            | AppEvent::SessionLoopObserved { context_id, .. } => Some(*context_id),
            AppEvent::StopFinished { session_id, .. }
            | AppEvent::PendingQuestionChecked { session_id, .. }
            | AppEvent::PendingQuestionReconciled { session_id, .. }
            | AppEvent::PendingQuestionRefreshed { session_id, .. }
            | AppEvent::ChildApprovalSnapshotLoaded { session_id, .. } => {
                self.context_id_for_session(session_id)
            }
            AppEvent::AnswerSubmitted { identity, .. } => {
                self.context_id_for_session(&identity.session_id)
            }
            _ => Some(self.chat.context_id),
        }
    }

    pub(super) async fn handle_event(&mut self, event: AppEvent) -> Result<()> {
        let Some(context_id) = self.event_context_target(&event) else {
            return Ok(());
        };
        if context_id == self.chat.context_id {
            return self.handle_event_current(event).await;
        }
        let Some(background) = self.take_cached_context_id(context_id) else {
            return Ok(());
        };
        let key = background.cache_key();
        let foreground = self.enter_background(background, key);
        let mark_unread = !matches!(
            &event,
            AppEvent::ClipboardRead { .. }
                | AppEvent::SessionLoopDiscovered { .. }
                | AppEvent::SessionLoopObserved { .. }
        );
        let result = self.handle_event_current(event).await;
        if mark_unread {
            self.chat.background_unread = self.chat.background_unread.saturating_add(1);
        }
        self.restore_foreground(foreground);
        result
    }

    fn question_identity(&self) -> Option<QuestionIdentity> {
        self.pending_question
            .as_ref()
            .or(self.dismissed_question.as_ref())
            .map(ActiveQuestion::identity)
    }

    pub(super) fn handle_session_sse_event(&mut self, message: SessionSseEvent) -> Result<()> {
        let (session_id, stream_epoch) = message.source();
        if self.chat.session_id.as_deref() == Some(session_id) {
            return self.handle_session_sse_event_current(message);
        }
        let Some(background) = self.take_cached_session(session_id) else {
            return Ok(());
        };
        if background.sse_epoch != stream_epoch {
            self.cache_context(background);
            return Ok(());
        }
        let foreground = self.enter_background(background, session_id.to_owned());
        let update = BackgroundUpdate::before(self, &message);
        let result = self.handle_session_sse_event_current(message);
        self.chat.background_unread = self.chat.background_unread.saturating_add(1);
        if let Some((level, text)) = update.notice(self) {
            self.notify(level, text);
        }
        self.restore_foreground(foreground);
        result
    }

    fn handle_session_sse_event_current(&mut self, message: SessionSseEvent) -> Result<()> {
        let (session_id, epoch) = message.source();
        if self.chat.session_id.as_deref() != Some(session_id) || self.sse_epoch != epoch {
            return Ok(());
        }
        match message {
            SessionSseEvent::Event { event, .. } => {
                self.chat.observed_activity = None;
                self.handle_sse_event(*event)
            }
            SessionSseEvent::Connected {
                session_id,
                reconnecting,
                ..
            } => {
                self.connected = true;
                self.stream_disconnected = false;
                self.chat.run_status.connection = ConnectionStatus::Online;
                self.chat.observed_activity = None;
                if reconnecting {
                    self.record_activity(
                        ActivityKind::Connection,
                        NoticeLevel::Info,
                        "Event stream reconnected",
                    );
                    self.status_message = "SSE reconnected — synchronizing".to_string();
                    self.active_needs_history_refresh = true;
                    self.chat.note_update();
                }
                // Answer submission deliberately attaches a fresh stream
                // before POST. Its watch readiness can wake the POST task
                // before this Connected control message reaches the UI loop;
                // a pending GET issued here could then observe the consumed
                // question as `none` and invalidate the still-pending
                // AnswerSubmitted result. The answer outcome owns
                // reconciliation while the modal is submitting.
                if self
                    .pending_question
                    .as_ref()
                    .is_none_or(|question| !question.submitting)
                {
                    self.reconcile_pending_question_after_stream_connect(session_id.clone());
                    self.refresh_child_approvals(session_id.clone());
                }
                if reconnecting && self.routing_background_session.is_none() {
                    self.refresh_task_plan_snapshot(session_id);
                }
                Ok(())
            }
            SessionSseEvent::TransportFailed { message, .. } => {
                // Transport failure is not an AgentEvent::Error: the server
                // may still be waiting on the visible question. Detach the
                // exhausted stream but preserve modal/dismissed state, draft,
                // identity, and answer epoch for a safe retry.
                self.detach_stream();
                self.connected = false;
                self.stream_disconnected = true;
                self.chat.run_status.connection = ConnectionStatus::Offline;
                self.active_needs_history_refresh = true;
                self.chat.note_update();
                self.record_activity(
                    ActivityKind::Connection,
                    NoticeLevel::Error,
                    format!("Event stream offline: {message}"),
                );
                self.notify(NoticeLevel::Error, format!("SSE disconnected: {message}"));
                Ok(())
            }
        }
    }
}

impl SessionSseEvent {
    fn source(&self) -> (&str, u64) {
        match self {
            Self::Event {
                session_id,
                stream_epoch,
                ..
            }
            | Self::Connected {
                session_id,
                stream_epoch,
                ..
            }
            | Self::TransportFailed {
                session_id,
                stream_epoch,
                ..
            } => (session_id, *stream_epoch),
        }
    }
}

enum BackgroundUpdate {
    Reconnected,
    Question(Option<QuestionIdentity>),
    Complete,
    Cancelled,
    Quiet,
}

impl BackgroundUpdate {
    fn before(app: &App, message: &SessionSseEvent) -> Self {
        match message {
            SessionSseEvent::Connected {
                reconnecting: true, ..
            } => Self::Reconnected,
            SessionSseEvent::Event { event, .. } => match event.as_ref() {
                AgentEvent::NeedClarification { .. }
                | AgentEvent::ToolApprovalRequested { .. }
                | AgentEvent::ChildApprovalRequested { .. } => {
                    Self::Question(app.question_identity())
                }
                AgentEvent::Complete { .. } => Self::Complete,
                AgentEvent::Cancelled { .. } => Self::Cancelled,
                _ => Self::Quiet,
            },
            _ => Self::Quiet,
        }
    }

    fn notice(self, app: &App) -> Option<(NoticeLevel, &'static str)> {
        let pending = app.chat.parent_terminal_pending;
        let text = match self {
            Self::Reconnected => "Background event stream reconnected",
            Self::Question(previous) => {
                let current = app.question_identity();
                if current.is_some() && current == previous {
                    return None;
                }
                return Some((
                    NoticeLevel::Warn,
                    "Background session is waiting for a decision",
                ));
            }
            Self::Complete if pending => {
                "Background parent completed; child agents are still running"
            }
            Self::Complete if !app.chat.streaming => "Background run completed",
            Self::Cancelled if pending => {
                "Background parent cancelled; child agents are still running"
            }
            Self::Cancelled => "Background run cancelled",
            Self::Quiet | Self::Complete => return None,
        };
        Some((NoticeLevel::Info, text))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn late_clipboard_read_returns_to_a_parked_local_draft_without_an_unread_badge() {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.chat.session_id = Some("visible".into());
        app.chat.textarea.insert_str("foreground");
        app.status_message = "still here".into();
        app.answer_epoch = 21;
        let id = app.allocate_context_id();
        let mut draft = SessionUiContext::blank(id);
        draft.chat.textarea.insert_str("parked");
        draft.chat.reading_clipboard = true;
        draft.answer_epoch = 34;
        let key = draft.cache_key();
        app.cache_context(draft);
        for target in [id.wrapping_add(10), id] {
            app.handle_event(AppEvent::ClipboardRead {
                context_id: target,
                result: Ok(ClipboardContents {
                    image: None,
                    text: Some("!".into()),
                }),
            })
            .await
            .unwrap();
        }
        assert_eq!(app.chat.textarea.lines().join(""), "foreground");
        assert_eq!(app.status_message, "still here");
        assert_eq!(app.answer_epoch, 21);
        assert_eq!(app.session_views.len(), 1);
        let parked = &app.session_views[&key];
        assert_eq!(parked.chat.textarea.lines().join(""), "parked!");
        assert_eq!(parked.answer_epoch, 34);
        assert_eq!(parked.chat.background_unread, 0);
        assert!(!parked.chat.reading_clipboard);
        assert!(app.routing_background_session.is_none());
    }

    #[test]
    fn failed_stream_only_detaches_the_matching_generation_of_the_background_session() {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.chat.session_id = Some("open".into());
        app.connected = true;
        app.sse_epoch = 44;
        let mut parked = SessionUiContext::blank(app.allocate_context_id());
        parked.chat.session_id = Some("other".into());
        parked.sse_epoch = 9;
        app.cache_context(parked);
        for (stream_epoch, expected) in [(8, false), (9, true)] {
            app.handle_session_sse_event(SessionSseEvent::TransportFailed {
                session_id: "other".into(),
                stream_epoch,
                message: "offline".into(),
            })
            .unwrap();
            assert!(app.connected);
            assert_eq!(app.sse_epoch, 44);
            assert!(!app.stream_disconnected);
            let other = &app.session_views["other"];
            assert_eq!(other.chat.background_unread, usize::from(expected));
            assert_eq!(other.stream_disconnected, expected);
            assert_eq!(other.needs_history_refresh, expected);
        }
    }
}
