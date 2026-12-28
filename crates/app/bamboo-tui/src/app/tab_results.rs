//! Tab refreshes retain the last usable data while a request is in flight or fails.
use super::*;
use crate::event::Loaded;

pub(super) fn finish_load<T>(
    loading: &mut bool,
    error: &mut Option<String>,
    result: Loaded<T>,
) -> Option<T> {
    *loading = false;
    match result {
        Ok(value) => {
            *error = None;
            Some(value)
        }
        Err(message) => {
            *error = Some(message);
            None
        }
    }
}

impl App {
    pub(super) fn on_sessions_loaded(
        &mut self,
        observation_epoch: u64,
        result: Loaded<ListSessionsEnvelope>,
    ) {
        if observation_epoch < self.sessions.summary_observation_epoch {
            return;
        }
        let tab = &mut self.sessions;
        tab.summary_observation_epoch = observation_epoch;
        tab.loop_lookup = None;
        let Some(page) = finish_load(&mut tab.loading, &mut tab.error, result) else {
            return;
        };
        self.observe_cached_summaries(&page.sessions, observation_epoch);
        let tab = &mut self.sessions;
        tab.select(tab.selected.min(page.sessions.len().saturating_sub(1)));
        tab.total = page.total;
        tab.offset = page.offset;
        tab.page_limit = page.limit;
        tab.next_offset = page.next_offset;
        tab.sessions = page.sessions;
    }

    pub(super) fn on_selected_session_loop_status_loaded(
        &mut self,
        generation: u64,
        session_id: String,
        result: Result<Option<SessionLoopPreview>, ()>,
    ) {
        if generation == self.sessions.loop_status_generation
            && matches!(
                self.selected_session_loop_lookup(),
                Some(lookup) if lookup.session_id == session_id && matches!(lookup.status, SessionListLoopStatus::Loading)
            )
        {
            self.sessions.loop_lookup = Some(SessionLoopLookup {
                session_id,
                status: match result {
                    Ok(preview) => SessionListLoopStatus::Available(preview),
                    Err(()) => SessionListLoopStatus::Unavailable,
                },
            });
        }
    }

    /// A delayed completion may refresh the picker it came from, never a replacement
    /// picker or an editor opened since the request started.
    pub(super) fn refresh_after_session_action(
        &mut self,
        succeeded: bool,
        session_picker_epoch: Option<u64>,
    ) {
        if succeeded
            && self.session_picker.as_ref().is_some_and(|picker| {
                Some(picker.epoch) == session_picker_epoch
                    && matches!(picker.mode, SessionPickerMode::Browse)
            })
        {
            self.reload_session_picker();
        }
        self.load_tab_data();
    }

    pub(super) fn on_action_done(
        &mut self,
        outcome: Loaded<String>,
        reload_tab: bool,
        session_picker_epoch: Option<u64>,
    ) {
        let succeeded = outcome.is_ok();
        match outcome {
            Ok(msg) => self.notify(NoticeLevel::Info, msg),
            Err(msg) => self.notify(NoticeLevel::Error, msg),
        }
        if reload_tab {
            self.refresh_after_session_action(succeeded, session_picker_epoch);
        }
    }

    pub(super) fn on_task_plan_snapshot_loaded(
        &mut self,
        epoch: u64,
        session_id: String,
        plan_revision: u64,
        result: Loaded<(TaskListResponse, Option<PlanModeState>)>,
    ) {
        if epoch != self.task_plan_epoch || self.chat.session_id.as_deref() != Some(&session_id) {
            return;
        }
        self.task_plan_task = None;
        match result {
            Ok((tasks, plan_mode)) => {
                self.chat.task_progress.install_snapshot(&session_id, tasks);
                if self.chat.run_status.plan_revision == plan_revision {
                    self.chat.plan_mode = plan_mode.is_some();
                    self.chat.run_status.restore_plan(plan_mode);
                }
            }
            Err(error) => {
                if self.task_plan.is_some() {
                    self.status_message = format!("Task/plan refresh failed: {error}");
                }
                self.chat.task_progress.fail_refresh(&session_id, error);
            }
        }
    }
}

impl ScheduleRunsPane {
    pub(super) fn finish_load(&mut self, result: Loaded<Vec<ScheduleRunView>>) {
        if std::mem::take(&mut self.refreshing) {
            match result {
                Ok(runs) => self.install_refreshed_runs(runs),
                Err(error) => self.refresh_error = Some(error),
            }
        } else if matches!(self.content, ScheduleRunsContent::Loading) {
            self.content = result.map_or_else(ScheduleRows::Failed, ScheduleRows::Loaded);
        }
    }
}

impl App {
    /// A refresh or a cancellation can change which session belongs to the
    /// selected run. Recheck a pending open only for the matched pane.
    pub(super) fn update_schedule_runs(
        &mut self,
        request_id: u64,
        schedule_id: &str,
        apply: impl FnOnce(&mut ScheduleRunsPane),
    ) {
        let Some(pane) = self
            .schedule_runs
            .as_mut()
            .filter(|pane| pane.request_id == request_id && pane.schedule_id == schedule_id)
        else {
            return;
        };
        apply(pane);
        if !self.schedule_run_session_is_opening() {
            self.cancel_schedule_run_session_open();
        }
    }
    pub(super) fn on_schedule_sessions_loaded(
        &mut self,
        request_id: u64,
        schedule_id: &str,
        result: Loaded<Vec<SessionSummary>>,
    ) {
        if let Some(pane) = self.schedule_sessions.as_mut().filter(|pane| {
            pane.request_id == request_id
                && pane.schedule_id == schedule_id
                && matches!(pane.content, ScheduleSessionsContent::Loading)
        }) {
            self.schedule_sessions_task = None;
            pane.content = result.map_or_else(ScheduleRows::Failed, ScheduleRows::Loaded);
        }
    }
    pub(super) fn on_schedule_deleted(&mut self, schedule_id: &str, result: Loaded<()>) {
        if self.deleting_schedule_id.as_deref() == Some(schedule_id) {
            self.deleting_schedule_id = None;
        }
        match result {
            Ok(()) => self.notify(NoticeLevel::Info, "Schedule deleted"),
            Err(error) => self.notify(NoticeLevel::Error, error),
        }
        self.load_tab_data();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn refresh_failure_preserves_data_and_a_later_success_clears_the_error() {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.config.loading = true;
        let old = serde_json::json!({"theme":"old"});
        app.config.config = Some(old.clone());
        app.handle_event(AppEvent::Resize(12, 5)).await.unwrap();
        app.handle_event(AppEvent::ConfigLoaded(Err("unavailable".into())))
            .await
            .unwrap();
        assert_eq!(app.config.config, Some(old));
        assert_eq!(app.config.error.as_deref(), Some("unavailable"));
        assert!(!app.config.loading);
        let next = serde_json::json!({"theme":"new"});
        app.handle_event(AppEvent::ConfigLoaded(Ok(next.clone())))
            .await
            .unwrap();
        assert_eq!(app.config.config, Some(next));
        assert!(app.config.error.is_none());
    }

    #[tokio::test]
    async fn session_mutations_refresh_only_the_originating_browser_after_success() {
        for delete in [false, true] {
            for (success, origin, editing, refresh) in [
                (true, true, false, true),
                (true, false, false, false),
                (false, true, false, false),
                (true, true, true, false),
            ] {
                let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
                app.open_session_picker();
                let epoch = app.picker_epoch;
                let session_picker_epoch = Some(if origin { epoch } else { epoch.wrapping_sub(1) });
                if editing {
                    app.session_picker.as_mut().unwrap().mode = SessionPickerMode::Pinning {
                        session_id: "other".into(),
                        target: true,
                        loading_version: true,
                        submitting: false,
                        error: None,
                    };
                }
                let result = if success {
                    Ok(())
                } else {
                    Err("failed".to_string())
                };
                let event = if delete {
                    AppEvent::SessionDeleted {
                        session_id: "removed".into(),
                        result,
                        session_picker_epoch,
                    }
                } else {
                    AppEvent::ActionDone {
                        outcome: result.map(|()| "done".into()),
                        reload_tab: true,
                        session_picker_epoch,
                    }
                };
                app.handle_event(event).await.unwrap();
                let picker = app.session_picker.as_ref().unwrap();
                assert_eq!(picker.epoch != epoch, refresh);
                assert_eq!(
                    matches!(picker.mode, SessionPickerMode::Pinning { .. }),
                    editing
                );
            }
        }
    }
}
