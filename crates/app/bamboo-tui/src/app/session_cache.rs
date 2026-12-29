//! Retain and restore session contexts and project their latest activity.
use super::*;

/// Result of a session resume (history + summary + pending question fetched
/// off the event loop), posted back as `AppEvent::SessionOpened`. Kept
/// separate from `ChatState` since it's a one-shot transfer object, not
/// long-lived UI state.
pub struct OpenedSession {
    pub messages: Vec<ChatMessage>,
    pub parent_session_id: Option<String>,
    pub model: String,
    pub provider: Option<String>,
    pub reasoning_effort: Option<ReasoningEffort>,
    pub project_id: Option<String>,
    pub permission_mode: SessionPermissionMode,
    pub bypass_permissions: bool,
    pub is_running: bool,
    pub running_child_count: u32,
    pub last_run_status: Option<String>,
    pub pending: Option<PendingQuestion>,
    /// The server dropped older messages to stay under its cold-fetch cap.
    pub truncated: bool,
    /// Pre-cap message count, for the "showing last N of M" notice.
    pub total_message_count: usize,
}

pub(super) fn same_history_snapshot(before: &SessionSummary, after: &SessionSummary) -> bool {
    before.id == after.id
        && before.parent_session_id == after.parent_session_id
        && before.is_running == after.is_running
        && before.has_pending_question == after.has_pending_question
        && before.running_child_count == after.running_child_count
        && before.last_run_status == after.last_run_status
        && before.message_count == after.message_count
        && before.updated_at == after.updated_at
}

impl App {
    pub(super) fn allocate_context_id(&mut self) -> u64 {
        self.next_context_id = self.next_context_id.wrapping_add(1).max(1);
        self.next_context_id
    }

    pub(super) fn next_summary_observation_epoch(&mut self) -> u64 {
        self.summary_observation_epoch = self.summary_observation_epoch.wrapping_add(1).max(1);
        self.summary_observation_epoch
    }

    pub(super) fn cancel_opening_session(&mut self) {
        if let Some(task) = self.opening_session_task.take() {
            task.abort();
        }
        self.opening_session_id = None;
        self.opening_schedule_session = None;
    }

    fn active_context_is_meaningful(&self) -> bool {
        self.chat.session_id.is_some() || self.chat.streaming || self.pending_question.is_some()
    }

    pub(super) fn cache_context(&mut self, context: SessionUiContext) {
        let key = context.cache_key();
        if let Some(mut replaced) = self.session_views.remove(&key) {
            replaced.abort_background_work();
        }
        self.session_view_order.retain(|existing| existing != &key);
        self.session_view_order.push_back(key.clone());
        self.session_views.insert(key, context);

        while self.session_views.len() > MAX_SESSION_UI_STATES {
            let Some(oldest) = self.session_view_order.pop_front() else {
                break;
            };
            if let Some(mut evicted) = self.session_views.remove(&oldest) {
                evicted.abort_background_work();
            }
        }
        self.enforce_subscription_limit();
    }

    pub(super) fn park_active_context(&mut self) {
        let meaningful = self.active_context_is_meaningful();
        let mut context = self.take_active_context();
        if meaningful {
            self.cache_context(context);
        } else {
            context.abort_background_work();
        }
    }

    pub(super) fn take_cached_session(&mut self, session_id: &str) -> Option<SessionUiContext> {
        self.session_view_order
            .retain(|existing| existing != session_id);
        self.session_views.remove(session_id)
    }

    fn cached_key_for_context(&self, context_id: u64) -> Option<String> {
        self.session_views
            .iter()
            .find_map(|(key, context)| (context.chat.context_id == context_id).then(|| key.clone()))
    }

    pub(super) fn context_id_for_session(&self, session_id: &str) -> Option<u64> {
        if self.chat.session_id.as_deref() == Some(session_id) {
            return Some(self.chat.context_id);
        }
        self.session_views
            .get(session_id)
            .map(|context| context.chat.context_id)
    }

    pub(super) fn take_cached_context_id(&mut self, context_id: u64) -> Option<SessionUiContext> {
        let key = self.cached_key_for_context(context_id)?;
        self.session_view_order.retain(|existing| existing != &key);
        self.session_views.remove(&key)
    }

    pub(super) fn enforce_subscription_limit(&mut self) {
        let mut subscriptions = usize::from(self.sse_task.is_some())
            + self
                .session_views
                .values()
                .filter(|context| context.sse_task.is_some())
                .count();
        if subscriptions <= MAX_SESSION_SUBSCRIPTIONS {
            return;
        }
        let oldest = self.session_view_order.iter().cloned().collect::<Vec<_>>();
        for key in oldest {
            if subscriptions <= MAX_SESSION_SUBSCRIPTIONS {
                break;
            }
            let Some(context) = self.session_views.get_mut(&key) else {
                continue;
            };
            let Some(task) = context.sse_task.take() else {
                continue;
            };
            task.abort();
            context.sse_tx = None;
            context.sse_rx = None;
            context.sse_ready = None;
            context.sse_epoch = context.sse_epoch.wrapping_add(1);
            context.pending_reconcile_epoch = context.pending_reconcile_epoch.wrapping_add(1);
            context.stream_disconnected =
                context.chat.streaming || context.chat.parent_terminal_pending;
            if context.stream_disconnected {
                context.chat.run_status.connection = ConnectionStatus::Offline;
            }
            context.needs_history_refresh = true;
            subscriptions -= 1;
        }
    }

    pub(super) fn prepare_visible_session_switch(&mut self) {
        self.terminal_settings = None;
        self.fence_copy_picker = None;
        self.close_schedule_sessions();
        self.schedule_rename = None;
        self.schedule_cadence = None;
        self.schedule_prompt = None;
        self.chat.pressed_block = None;
        self.chat.pressed_attachment_remove = None;
        self.invalidate_permission_mode_context();
        if self.session_picker.is_some() {
            self.pending_delete = None;
        }
        self.close_subagent_tree();
        self.close_task_plan();
        self.cancel_task_plan_refresh();
        self.close_session_picker();
        self.close_model_picker();
        self.close_command_palette();
    }

    /// Fast path for a recent session whose transcript and live subscription
    /// are still resident. A context marked stale deliberately falls back to
    /// `resume_session` so history closes any SSE gap before it is displayed.
    pub(super) fn activate_cached_session(&mut self, session_id: &str) -> bool {
        if self.chat.session_id.as_deref() == Some(session_id)
            && self.chat.history_loaded
            && !self.active_needs_history_refresh
        {
            self.chat.background_unread = 0;
            self.schedule_rename = None;
            self.schedule_cadence = None;
            self.schedule_prompt = None;
            self.set_tab(Tab::Chat);
            self.status_message = "Session already active".to_string();
            self.discover_active_loop();
            return true;
        }
        let Some(context) = self.take_cached_session(session_id) else {
            return false;
        };
        if context.needs_history_refresh {
            self.cache_context(context);
            return false;
        }
        self.prepare_visible_session_switch();
        self.park_active_context();
        self.install_active_context(context);
        self.chat.background_unread = 0;
        self.set_tab(Tab::Chat);
        self.status_message = if self.pending_question.is_some() {
            "Switched session — waiting for a decision".to_string()
        } else if self.chat.streaming {
            "Switched session — streaming".to_string()
        } else {
            "Switched session".to_string()
        };
        self.discover_active_loop();
        true
    }

    fn activity_from_parts(
        chat: &ChatState,
        pending_question: bool,
        stream_disconnected: bool,
        active: bool,
        fallback_key: Option<&str>,
    ) -> Option<SessionActivity> {
        if chat.session_id.is_none()
            && !chat.streaming
            && chat.messages.is_empty()
            && chat.current_response.is_empty()
            && chat.current_tool_calls.is_empty()
            && chat.current_reasoning.is_empty()
            && chat.current_terminal_status.is_none()
            && chat.background_unread == 0
            && chat.textarea.lines().iter().all(String::is_empty)
        {
            return None;
        }
        let session_id = chat
            .session_id
            .clone()
            .or_else(|| fallback_key.map(str::to_string))?;
        let terminal = chat.current_terminal_status.as_deref().or_else(|| {
            chat.messages
                .iter()
                .rev()
                .find_map(|message| message.terminal_status.as_deref())
        });
        let status = if pending_question {
            SessionActivityStatus::Waiting
        } else if let Some(observed) = chat.observed_activity {
            observed
        } else if stream_disconnected && (chat.streaming || chat.parent_terminal_pending) {
            SessionActivityStatus::Disconnected
        } else if chat.streaming || chat.parent_terminal_pending {
            SessionActivityStatus::Running
        } else if terminal.is_some_and(|status| {
            let status = status.to_ascii_lowercase();
            status.contains("error") || status.contains("fail")
        }) {
            SessionActivityStatus::Failed
        } else if terminal.is_some() {
            SessionActivityStatus::Completed
        } else {
            SessionActivityStatus::Idle
        };
        Some(SessionActivity {
            session_id,
            status,
            unread: chat.background_unread,
            active,
        })
    }

    fn activity_from_summary(summary: &SessionSummary) -> SessionActivityStatus {
        if summary.has_pending_question {
            SessionActivityStatus::Waiting
        } else if summary.is_running || summary.running_child_count > 0 {
            SessionActivityStatus::Running
        } else if summary.last_run_status.as_deref().is_some_and(|status| {
            let status = status.to_ascii_lowercase();
            status.contains("error") || status.contains("fail")
        }) {
            SessionActivityStatus::Failed
        } else if summary.last_run_status.is_some() {
            SessionActivityStatus::Completed
        } else {
            SessionActivityStatus::Idle
        }
    }

    /// Install a summary only when its request was issued after every summary
    /// already seen by this cached context. Server `updated_at` alone cannot
    /// order runner-backed fields such as `is_running` and
    /// `running_child_count`, so all summary-producing requests share a local
    /// observation epoch allocated before they are spawned.
    fn apply_summary_to_cached_context(
        context: &mut SessionUiContext,
        summary: &SessionSummary,
        observation_epoch: u64,
    ) -> Option<SessionActivityStatus> {
        if context.sse_task.is_some()
            || observation_epoch <= context.chat.latest_summary_observation_epoch
        {
            return None;
        }
        context.chat.latest_summary_observation_epoch = observation_epoch;
        if !summary.has_pending_question
            && (context.pending_question.is_some()
                || context.dismissed_question.is_some()
                || context.answer_task.is_some())
        {
            context.answer_epoch = context.answer_epoch.wrapping_add(1);
            if let Some(task) = context.answer_task.take() {
                task.abort();
            }
            context.pending_question = None;
            context.dismissed_question = None;
            context.pending_answer_run_started = false;
        }

        let status = Self::activity_from_summary(summary);
        context.chat.observed_activity = Some(status);
        context.chat.streaming = summary.is_running || summary.has_pending_question;
        context.chat.parent_terminal_pending =
            !summary.is_running && summary.running_child_count > 0;
        context.chat.current_terminal_status = summary.last_run_status.clone();
        context.chat.model.clone_from(&summary.model);
        context.chat.provider = summary
            .model_ref
            .as_ref()
            .map(|model_ref| model_ref.provider.clone())
            .or_else(|| summary.provider.clone());
        context.chat.reasoning_effort = summary.reasoning_effort;
        context
            .chat
            .parent_session_id
            .clone_from(&summary.parent_session_id);
        context.chat.project_id.clone_from(&summary.project_id);
        context.chat.permission_mode = summary.permission_mode;
        context.chat.bypass_permissions = summary.bypass_permissions;
        context.chat.run_status.restore_summary(
            summary.is_running,
            summary.has_pending_question,
            summary.last_run_status.as_deref(),
        );
        context.stream_disconnected = false;
        // A lightweight summary proves status, not transcript contents.
        context.needs_history_refresh = true;
        Some(status)
    }

    pub(super) fn observe_cached_summaries(
        &mut self,
        summaries: &[SessionSummary],
        observation_epoch: u64,
    ) {
        let mut notices = Vec::new();
        for summary in summaries {
            if let Some(context) = self.session_views.get_mut(&summary.id) {
                let previous = Self::activity_from_parts(
                    &context.chat,
                    context.pending_question.is_some() || context.dismissed_question.is_some(),
                    context.stream_disconnected,
                    false,
                    Some(&summary.id),
                )
                .map(|activity| activity.status)
                .unwrap_or(SessionActivityStatus::Idle);
                let Some(status) =
                    Self::apply_summary_to_cached_context(context, summary, observation_epoch)
                else {
                    continue;
                };
                if status != previous {
                    if let Some((level, text)) = Self::background_transition_notice(status) {
                        context.chat.background_unread =
                            context.chat.background_unread.saturating_add(1);
                        notices.push((summary.id.clone(), level, text));
                    }
                }
            }
        }
        for (session_id, level, text) in notices {
            self.notify_background_session(session_id, level, text);
        }
    }

    fn background_transition_notice(
        status: SessionActivityStatus,
    ) -> Option<(NoticeLevel, &'static str)> {
        match status {
            SessionActivityStatus::Running => Some((
                NoticeLevel::Info,
                "Background run continues (status monitoring restored)",
            )),
            SessionActivityStatus::Waiting => Some((
                NoticeLevel::Warn,
                "Background session is waiting for a decision",
            )),
            SessionActivityStatus::Completed => {
                Some((NoticeLevel::Info, "Background run completed"))
            }
            SessionActivityStatus::Failed => Some((NoticeLevel::Error, "Background run failed")),
            SessionActivityStatus::Disconnected | SessionActivityStatus::Idle => None,
        }
    }

    pub(crate) fn session_activity(&self, session_id: &str) -> Option<SessionActivity> {
        if self.chat.session_id.as_deref() == Some(session_id) {
            return Self::activity_from_parts(
                &self.chat,
                self.pending_question.is_some() || self.dismissed_question.is_some(),
                self.stream_disconnected,
                true,
                Some(session_id),
            );
        }
        let context = self.session_views.get(session_id)?;
        Self::activity_from_parts(
            &context.chat,
            context.pending_question.is_some() || context.dismissed_question.is_some(),
            context.stream_disconnected,
            false,
            Some(session_id),
        )
    }

    pub(crate) fn session_activity_for_summary(
        &self,
        summary: &SessionSummary,
    ) -> Option<SessionActivity> {
        let mut activity = self.session_activity(&summary.id)?;
        let has_no_live_subscription = if activity.active {
            self.sse_task.is_none()
        } else {
            self.session_views
                .get(&summary.id)
                .is_some_and(|context| context.sse_task.is_none())
        };
        if has_no_live_subscription {
            // A freshly fetched Sessions/picker row is more authoritative
            // than disconnected or last-polled state when there is no live
            // SSE, including for the foreground session.
            activity.status = Self::activity_from_summary(summary);
        }
        Some(activity)
    }

    pub(crate) fn session_strip_activities(&self) -> Vec<SessionActivity> {
        let mut activities = Vec::new();
        let active_key = format!("@local:{}", self.chat.context_id);
        if let Some(active) = Self::activity_from_parts(
            &self.chat,
            self.pending_question.is_some() || self.dismissed_question.is_some(),
            self.stream_disconnected,
            true,
            Some(&active_key),
        ) {
            activities.push(active);
        }
        for key in self.session_view_order.iter().rev() {
            let Some(context) = self.session_views.get(key) else {
                continue;
            };
            let Some(activity) = Self::activity_from_parts(
                &context.chat,
                context.pending_question.is_some() || context.dismissed_question.is_some(),
                context.stream_disconnected,
                false,
                Some(key),
            ) else {
                continue;
            };
            if activity.status != SessionActivityStatus::Idle || activity.unread > 0 {
                activities.push(activity);
            }
            if activities.len() >= MAX_SESSION_SUBSCRIPTIONS {
                break;
            }
        }
        activities
    }

    pub(crate) fn active_run_phase(&self) -> RunPhase {
        let question = self
            .pending_question
            .as_ref()
            .or(self.dismissed_question.as_ref());
        match question.map(|question| &question.kind) {
            Some(ActiveQuestionKind::Clarification) => RunPhase::WaitingForInput,
            Some(
                ActiveQuestionKind::Permission(_)
                | ActiveQuestionKind::PermissionUnavailable { .. }
                | ActiveQuestionKind::ChildApproval(_),
            ) => RunPhase::WaitingForPermission,
            None => self.chat.run_status.phase,
        }
    }

    /// Resolve connection state from the per-session stream rather than the
    /// global health bit alone. The SSE readiness watch flips false while its
    /// retry loop is active, so reconnecting is visible even before another
    /// parsed event reaches the reducer.
    pub(crate) fn active_connection_status(&self) -> ConnectionStatus {
        if self.sse_task.is_some() {
            let ready = self.sse_ready.as_ref().is_some_and(|ready| *ready.borrow());
            if ready {
                return ConnectionStatus::Online;
            }
            return if self.chat.run_status.connection == ConnectionStatus::Online {
                ConnectionStatus::Reconnecting
            } else {
                ConnectionStatus::Connecting
            };
        }
        if self.stream_disconnected {
            ConnectionStatus::Offline
        } else if self.connected {
            ConnectionStatus::Online
        } else {
            ConnectionStatus::Offline
        }
    }

    pub(super) fn refresh_evicted_session_statuses(&mut self) {
        if self.background_status_poll_task.is_some() {
            return;
        }
        let ordered_keys = self.session_view_order.iter().cloned().collect::<Vec<_>>();
        for key in ordered_keys {
            let Some(context) = self.session_views.get_mut(&key) else {
                continue;
            };
            if !context
                .sse_task
                .as_ref()
                .is_some_and(tokio::task::JoinHandle::is_finished)
            {
                continue;
            }
            context.sse_task = None;
            context.sse_tx = None;
            context.sse_rx = None;
            context.sse_ready = None;
            context.sse_epoch = context.sse_epoch.wrapping_add(1);
            context.pending_reconcile_epoch = context.pending_reconcile_epoch.wrapping_add(1);
            context.stream_disconnected =
                context.chat.streaming || context.chat.parent_terminal_pending;
            context.needs_history_refresh = true;
        }
        let targets = self
            .session_view_order
            .iter()
            .filter_map(|key| {
                let context = self.session_views.get(key)?;
                let session_id = context.chat.session_id.clone()?;
                if self.opening_session_id.as_deref() == Some(session_id.as_str()) {
                    return None;
                }
                (context.sse_task.is_none()
                    && (context.chat.streaming
                        || context.stream_disconnected
                        || context.chat.parent_terminal_pending))
                    .then_some((context.chat.context_id, session_id, context.sse_epoch))
            })
            .collect::<Vec<_>>();
        if targets.is_empty() {
            return;
        }
        let Some(tx) = self.event_tx.clone() else {
            return;
        };
        self.background_status_poll_epoch = self.background_status_poll_epoch.wrapping_add(1);
        let epoch = self.background_status_poll_epoch;
        let observation_epoch = self.next_summary_observation_epoch();
        let client = self.client.clone();
        self.background_status_poll_task = Some(tokio::spawn(async move {
            let mut results = futures::stream::iter(targets.into_iter().enumerate())
                .map(|(order, (context_id, session_id, stream_epoch))| {
                    let client = client.clone();
                    async move {
                        let result = match tokio::time::timeout(
                            BACKGROUND_STATUS_POLL_TIMEOUT,
                            client.get_session(&session_id),
                        )
                        .await
                        {
                            Ok(result) => result.map_err(|error| error.to_string()),
                            Err(_) => Err("background status request timed out".to_string()),
                        };
                        (order, context_id, session_id, stream_epoch, result)
                    }
                })
                .buffer_unordered(4)
                .collect::<Vec<_>>()
                .await;
            results.sort_by_key(|(order, ..)| *order);
            let results = results
                .into_iter()
                .map(|(_, context_id, session_id, stream_epoch, result)| {
                    (context_id, session_id, stream_epoch, result)
                })
                .collect();
            let _ = tx.send(AppEvent::BackgroundSessionStatusesLoaded {
                epoch,
                observation_epoch,
                results,
            });
        }));
    }

    pub(super) fn apply_background_statuses(
        &mut self,
        epoch: u64,
        observation_epoch: u64,
        results: Vec<(u64, String, u64, Result<SessionSummary, String>)>,
    ) {
        if epoch != self.background_status_poll_epoch {
            return;
        }
        self.background_status_poll_task = None;
        let mut notices = Vec::new();
        for (context_id, session_id, stream_epoch, result) in results {
            let Some(context) = self.session_views.get_mut(&session_id) else {
                continue;
            };
            if context.chat.context_id != context_id
                || context.sse_epoch != stream_epoch
                || context.sse_task.is_some()
            {
                continue;
            }
            let previous = Self::activity_from_parts(
                &context.chat,
                context.pending_question.is_some() || context.dismissed_question.is_some(),
                context.stream_disconnected,
                false,
                Some(&session_id),
            )
            .map(|activity| activity.status)
            .unwrap_or(SessionActivityStatus::Idle);
            let Ok(summary) = result else {
                // Retain the explicit reconnect state. The poll is retried by
                // the single coordinator rather than creating per-session
                // retry tasks or repeated error notifications.
                continue;
            };
            let Some(status) =
                Self::apply_summary_to_cached_context(context, &summary, observation_epoch)
            else {
                continue;
            };

            if status == previous {
                continue;
            }
            if let Some((level, text)) = Self::background_transition_notice(status) {
                context.chat.background_unread = context.chat.background_unread.saturating_add(1);
                notices.push((session_id, level, text));
            }
        }
        for (session_id, level, text) in notices {
            self.notify_background_session(session_id, level, text);
        }
    }
}
