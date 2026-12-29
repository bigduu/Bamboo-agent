//! Edit schedules and accept only replies for the current change.
use super::*;

impl App {
    /// Drive the schedule-delete confirmation. The server round-trip is
    /// spawned off the event loop so redraw and input remain responsive.
    pub(super) fn handle_schedule_delete_confirm_key(&mut self, key: KeyEvent) {
        let Some((id, _name)) = self.pending_schedule_delete.clone() else {
            return;
        };
        let Some(action) = self.resolve_context_action(ActionContext::ScheduleDeleteConfirm, key)
        else {
            return;
        };
        match action {
            ActionId::Confirm => {
                self.pending_schedule_delete = None;
                if self.deleting_schedule_id.is_some() {
                    self.notify(
                        NoticeLevel::Warn,
                        "Wait for the current schedule delete to finish",
                    );
                    return;
                }
                let Some(tx) = self.event_tx.clone() else {
                    self.notify(
                        NoticeLevel::Error,
                        "Schedule delete is not attached to an event loop",
                    );
                    return;
                };
                self.deleting_schedule_id = Some(id.clone());
                self.status_message = "Deleting schedule...".to_string();
                let client = self.client.clone();
                tokio::spawn(async move {
                    let result = client
                        .delete_schedule(&id)
                        .await
                        .map_err(|error| error.to_string());
                    let _ = tx.send(AppEvent::ScheduleDeleted {
                        schedule_id: id,
                        result,
                    });
                });
            }
            ActionId::Reject => {
                self.pending_schedule_delete = None;
            }
            _ => {}
        }
    }

    pub(super) fn handle_schedules_key(&mut self, key: KeyEvent) {
        // Note: when `schedule_form` is open, `handle_key` routes every key
        // straight to `handle_schedule_form_key` before reaching here.
        let action = self.resolve_context_action(ActionContext::Schedules, key);
        match action {
            Some(ActionId::NewSchedule) => {
                self.schedule_form = Some(ScheduleForm::default());
            }
            Some(ActionId::Activate) => self.open_schedule_runs(),
            Some(ActionId::OpenScheduleSessions) => self.open_schedule_sessions(),
            Some(ActionId::ToggleScheduleEnabled) => self.toggle_selected_schedule(),
            Some(ActionId::RenameSchedule) => self.open_schedule_rename(),
            Some(ActionId::EditScheduleInterval) => {
                self.open_schedule_cadence(ScheduleCadenceKind::Interval)
            }
            Some(ActionId::EditScheduleDailyTime) => {
                self.open_schedule_cadence(ScheduleCadenceKind::Clock(ScheduleClockKind::Daily))
            }
            Some(ActionId::EditScheduleWeeklyTime) => {
                self.open_schedule_cadence(ScheduleCadenceKind::Clock(ScheduleClockKind::Weekly))
            }
            Some(ActionId::EditScheduleMonthlyTime) => {
                self.open_schedule_cadence(ScheduleCadenceKind::Clock(ScheduleClockKind::Monthly))
            }
            Some(ActionId::EditScheduleOnceTime) => {
                self.open_schedule_cadence(ScheduleCadenceKind::OnceAt)
            }
            Some(ActionId::EditScheduleCronExpression) => {
                self.open_schedule_cadence(ScheduleCadenceKind::CronExpression)
            }
            Some(ActionId::EditSchedulePrompt) => self.open_schedule_prompt(),
            Some(ActionId::NavigateDown) if !self.schedules.schedules.is_empty() => {
                self.schedules.selected =
                    (self.schedules.selected + 1).min(self.schedules.schedules.len() - 1);
            }
            Some(ActionId::NavigateUp) => {
                self.schedules.selected = self.schedules.selected.saturating_sub(1);
            }
            Some(ActionId::DeleteSelection) => {
                if self.deleting_schedule_id.is_some() {
                    self.notify(
                        NoticeLevel::Warn,
                        "Wait for the current schedule delete to finish",
                    );
                    return;
                }
                if let Some(schedule) = self.schedules.schedules.get(self.schedules.selected) {
                    if self.schedule_edit_pending_for(&schedule.id) {
                        self.notify(NoticeLevel::Warn, "Wait for the schedule update to finish");
                        return;
                    }
                    self.pending_schedule_delete = Some((
                        schedule.id.clone(),
                        schedule
                            .name
                            .clone()
                            .unwrap_or_else(|| "(unnamed)".to_string()),
                    ));
                }
            }
            Some(ActionId::RunSchedule) => {
                if let (Some(schedule), Some(tx)) = (
                    self.schedules.schedules.get(self.schedules.selected),
                    self.event_tx.clone(),
                ) {
                    let id = schedule.id.clone();
                    let client = self.client.clone();
                    tokio::spawn(async move {
                        let outcome = match client.run_schedule_now(&id).await {
                            Ok(()) => Ok("Schedule triggered".to_string()),
                            Err(error) => Err(error.to_string()),
                        };
                        let _ = tx.send(AppEvent::ActionDone {
                            outcome,
                            reload_tab: false,
                            session_picker_epoch: None,
                        });
                    });
                }
            }
            _ => {}
        }
    }

    fn schedule_edit_pending_for(&self, id: &str) -> bool {
        self.rename_update.pending_for(id)
            || self.cadence_update.pending_for(id)
            || self.prompt_update.pending_for(id)
    }

    fn schedule_update_blocked(&self, id: &str) -> bool {
        self.schedule_edit_pending_for(id)
            || self.deleting_schedule_id.as_deref() == Some(id)
            || self.schedules.toggle_pending_for(id)
    }

    fn open_schedule_rename(&mut self) {
        let Some(schedule) = self.schedules.schedules.get(self.schedules.selected) else {
            return;
        };
        if self.schedule_rename_is_saving() || self.schedule_update_blocked(&schedule.id) {
            self.notify(NoticeLevel::Warn, "Wait for the schedule update to finish");
            return;
        }
        self.schedule_rename = Some(ScheduleRename {
            schedule_id: schedule.id.clone(),
            draft: schedule.name.clone().unwrap_or_default(),
            error: None,
        });
    }

    pub(crate) fn schedule_rename_is_saving(&self) -> bool {
        self.rename_update.pending.is_some()
    }

    pub(super) fn handle_schedule_rename_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::ScheduleRename, key);
        if self.schedule_rename_is_saving() {
            return;
        }
        let Some(rename) = self.schedule_rename.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::Cancel) => self.schedule_rename = None,
            Some(ActionId::Backspace) => {
                rename.draft.pop();
                rename.error = None;
            }
            Some(ActionId::Activate) => {
                let name = rename.draft.trim().to_owned();
                if name.is_empty() {
                    rename.error = Some("Enter a schedule name".into());
                    return;
                }
                let Some(tx) = self.event_tx.clone() else {
                    rename.error = Some("Host connection is unavailable".into());
                    return;
                };
                let schedule_id = rename.schedule_id.clone();
                let generation = self.rename_update.start(&schedule_id, name.clone());
                rename.error = None;

                let client = self.client.clone();
                tokio::spawn(async move {
                    let result = client
                        .rename_schedule(&schedule_id, &name)
                        .await
                        .map_err(|error| error.to_string());
                    let _ = tx.send(AppEvent::ScheduleRenameFinished {
                        generation,
                        schedule_id,
                        result,
                    });
                });
            }
            None => {
                if let Some(character) = text_character(key) {
                    rename.draft.push(character);
                    rename.error = None;
                }
            }
            _ => {}
        }
    }

    pub(super) fn finish_schedule_rename(
        &mut self,
        generation: u64,
        schedule_id: String,
        result: Result<String, String>,
    ) {
        let Some(result) = self.rename_update.finish_text(
            generation,
            &schedule_id,
            result,
            "Invalid schedule rename response",
        ) else {
            return;
        };
        match result {
            Ok(name) => {
                if let Some(row) = self
                    .schedules
                    .schedules
                    .iter_mut()
                    .find(|row| row.id == schedule_id)
                {
                    row.name = Some(name);
                }
                if self.schedule_rename.take().is_some() {
                    self.status_message = "Schedule renamed".into();
                }
                self.refresh_schedule_catalog_after_change();
            }
            Err(error) => {
                if let Some(rename) = self.schedule_rename.as_mut() {
                    rename.error = Some(error);
                }
            }
        }
    }

    fn open_schedule_cadence(&mut self, kind: ScheduleCadenceKind) {
        let Some(schedule) = self.schedules.schedules.get(self.schedules.selected) else {
            return;
        };
        let (draft, timezone, calendar_days) = match kind {
            ScheduleCadenceKind::Interval => {
                let Some(every_seconds) = schedule.interval_seconds else {
                    return;
                };
                (every_seconds.to_string(), None, None)
            }
            ScheduleCadenceKind::OnceAt => {
                let Some(draft) = schedule
                    .upcoming_once_at(Utc::now())
                    .and_then(format_schedule_once_at)
                else {
                    return;
                };
                (draft, None, None)
            }
            ScheduleCadenceKind::CronExpression => {
                let Some(expression) = &schedule.cron_expression else {
                    return;
                };
                let timezone = schedule.timezone.as_deref().unwrap_or("UTC").to_owned();
                (expression.clone(), Some(timezone), None)
            }
            ScheduleCadenceKind::Clock(kind) => {
                let Some(ScheduleClockTime {
                    hour,
                    minute,
                    second,
                }) = schedule.clock_time(kind)
                else {
                    return;
                };
                let draft = if second == 0 {
                    format!("{hour:02}:{minute:02}")
                } else {
                    format!("{hour:02}:{minute:02}:{second:02}")
                };
                let timezone = schedule.timezone.as_deref().unwrap_or("UTC").to_owned();
                let calendar_days = match kind {
                    ScheduleClockKind::Daily => None,
                    ScheduleClockKind::Weekly => schedule
                        .weekly_time
                        .as_ref()
                        .map(|weekly| format_schedule_weekdays(&weekly.weekdays)),
                    ScheduleClockKind::Monthly => schedule
                        .monthly_time
                        .as_ref()
                        .map(|monthly| format_schedule_month_days(&monthly.days)),
                };
                (draft, Some(timezone), calendar_days)
            }
        };
        if self.schedule_cadence_is_saving() || self.schedule_update_blocked(&schedule.id) {
            self.notify(NoticeLevel::Warn, "Wait for the schedule update to finish");
            return;
        }
        self.schedule_cadence = Some(ScheduleCadenceEdit {
            schedule_id: schedule.id.clone(),
            kind,
            timezone,
            calendar_days,
            draft,
            error: None,
        });
    }

    pub(crate) fn schedule_cadence_is_saving(&self) -> bool {
        self.cadence_update.pending.is_some()
    }

    pub(super) fn paste_cron_expression(&mut self, text: &str) {
        if self.schedule_cadence_is_saving() {
            return;
        }
        self.pending_key_sequence = None;
        if let Some(editor) = self.schedule_cadence.as_mut() {
            if text.chars().all(valid_cron_editor_character) {
                editor.draft.push_str(text);
                editor.error = None;
            } else {
                editor.error = Some(SCHEDULE_CRON_INPUT_ERROR.into());
            }
        }
    }

    pub(super) fn handle_schedule_cadence_key(&mut self, key: KeyEvent) {
        // Share the existing cadence editor's input and remappable save keys.
        let action = self.resolve_context_action(ActionContext::ScheduleInterval, key);
        if self.schedule_cadence_is_saving() {
            return;
        }
        let Some(edit) = self.schedule_cadence.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::Cancel) => self.schedule_cadence = None,
            Some(ActionId::Backspace) => {
                edit.draft.pop();
                edit.error = None;
            }
            Some(ActionId::ClearInput) => {
                edit.draft.clear();
                edit.error = None;
            }
            Some(ActionId::Activate) => {
                let value = match edit.value() {
                    Ok(value) => value,
                    Err(error) => {
                        edit.error = Some(error.into());
                        return;
                    }
                };
                let Some(tx) = self.event_tx.clone() else {
                    edit.error = Some("Host connection is unavailable".into());
                    return;
                };
                let schedule_id = edit.schedule_id.clone();
                let generation = self.cadence_update.start(&schedule_id, value.clone());
                edit.error = None;

                let client = self.client.clone();
                tokio::spawn(async move {
                    let result = match value {
                        ScheduleCadenceValue::Interval(seconds) => {
                            client.update_schedule_interval(&schedule_id, seconds).await
                        }
                        ScheduleCadenceValue::Clock(kind, time) => {
                            client
                                .update_schedule_clock_time(&schedule_id, kind, time)
                                .await
                        }
                        ScheduleCadenceValue::OnceAt(at) => {
                            client.update_schedule_once_at(&schedule_id, at).await
                        }
                        ScheduleCadenceValue::CronExpression(expression) => {
                            client
                                .update_schedule_cron_expression(&schedule_id, &expression)
                                .await
                        }
                    };
                    let _ = tx.send(AppEvent::ScheduleCadenceFinished {
                        generation,
                        schedule_id,
                        result: result.map_err(|error| error.to_string()),
                    });
                });
            }
            None => {
                if let Some(character) = text_character(key) {
                    edit.push_character(character);
                }
            }
            _ => {}
        }
    }

    pub(super) fn finish_schedule_cadence(
        &mut self,
        generation: u64,
        schedule_id: String,
        result: Result<Schedule, String>,
    ) {
        let Some(value) = self.cadence_update.finish(generation, &schedule_id) else {
            return;
        };
        let result = result.and_then(|schedule| {
            value.apply_reply(&schedule_id, schedule, &mut self.schedules.schedules)
        });
        match result {
            Ok(saved_status) => {
                if self
                    .schedule_cadence
                    .take_if(|edit| edit.schedule_id == schedule_id)
                    .is_some()
                {
                    self.status_message = saved_status;
                }
                self.refresh_schedule_catalog_after_change();
            }
            Err(error) => {
                if let Some(edit) = self
                    .schedule_cadence
                    .as_mut()
                    .filter(|edit| edit.schedule_id == schedule_id)
                {
                    edit.error = Some(error);
                }
            }
        }
    }

    fn open_schedule_prompt(&mut self) {
        let Some(schedule) = self.schedules.schedules.get(self.schedules.selected) else {
            return;
        };
        let Some(prompt) = schedule
            .prompt
            .as_deref()
            .filter(|prompt| !prompt.trim().is_empty())
        else {
            return;
        };
        if self.schedule_prompt_is_saving() || self.schedule_update_blocked(&schedule.id) {
            self.notify(NoticeLevel::Warn, "Wait for the schedule update to finish");
            return;
        }
        let mut textarea = TextArea::new(prompt.split('\n').map(str::to_string).collect());
        apply_textarea_palette(&mut textarea, self.theme);
        textarea.move_cursor(CursorMove::Bottom);
        textarea.move_cursor(CursorMove::End);
        self.schedule_prompt = Some(SchedulePromptEdit {
            schedule_id: schedule.id.clone(),
            textarea,
            error: None,
        });
    }

    pub(crate) fn schedule_prompt_is_saving(&self) -> bool {
        self.prompt_update.pending.is_some()
    }

    pub(super) fn handle_schedule_prompt_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::SchedulePrompt, key);
        if self.schedule_prompt_is_saving() {
            return;
        }
        let Some(edit) = self.schedule_prompt.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::Cancel) => self.schedule_prompt = None,
            Some(ActionId::SaveSchedulePrompt) => {
                let task_message = edit.textarea.lines().join("\n");
                if task_message.trim().is_empty() {
                    edit.error = Some("Enter a task prompt".into());
                    return;
                }
                let Some(tx) = self.event_tx.clone() else {
                    edit.error = Some("Host connection is unavailable".into());
                    return;
                };
                let schedule_id = edit.schedule_id.clone();
                let generation = self.prompt_update.start(&schedule_id, task_message.clone());
                edit.error = None;

                let client = self.client.clone();
                tokio::spawn(async move {
                    let result = client
                        .set_schedule_prompt(&schedule_id, &task_message)
                        .await
                        .map_err(|error| error.to_string());
                    let _ = tx.send(AppEvent::SchedulePromptFinished {
                        generation,
                        schedule_id,
                        result,
                    });
                });
            }
            None if text_widget_input_allowed(key) => {
                edit.textarea.input(key);
                edit.error = None;
            }
            _ => {}
        }
    }

    pub(super) fn finish_schedule_prompt(
        &mut self,
        generation: u64,
        schedule_id: String,
        result: Result<String, String>,
    ) {
        let Some(result) = self.prompt_update.finish_text(
            generation,
            &schedule_id,
            result,
            "Invalid schedule prompt response",
        ) else {
            return;
        };
        match result {
            Ok(task_message) => {
                if let Some(row) = self
                    .schedules
                    .schedules
                    .iter_mut()
                    .find(|row| row.id == schedule_id && row.prompt.is_some())
                {
                    row.prompt = Some(task_message);
                }
                if self
                    .schedule_prompt
                    .take_if(|edit| edit.schedule_id == schedule_id)
                    .is_some()
                {
                    self.status_message = "Task prompt saved".into();
                }
                self.refresh_schedule_catalog_after_change();
            }
            Err(error) => {
                if let Some(edit) = self
                    .schedule_prompt
                    .as_mut()
                    .filter(|edit| edit.schedule_id == schedule_id)
                {
                    edit.error = Some(error);
                }
            }
        }
    }

    fn refresh_schedule_catalog_after_change(&mut self) {
        // A catalog already in flight may have read the old saved fields.
        if std::mem::take(&mut self.schedules.loading) {
            if let Some(tx) = self.event_tx.clone() {
                self.load_schedule_catalog(self.client.clone(), tx);
            }
        }
    }

    fn toggle_selected_schedule(&mut self) {
        if self.schedules.has_pending_toggle() {
            return;
        }
        let (Some(schedule), Some(tx)) = (
            self.schedules.schedules.get(self.schedules.selected),
            self.event_tx.clone(),
        ) else {
            return;
        };
        let Some(enabled) = schedule.enabled else {
            return;
        };
        if self.schedule_update_blocked(&schedule.id) {
            return;
        }

        let schedule_id = schedule.id.clone();
        let enabled = !enabled;
        if self.schedules.toggle_error_for(&schedule_id).is_some() {
            self.schedules.toggle_error = None;
        }
        let generation = self.schedules.toggle.start(&schedule_id, enabled);

        let client = self.client.clone();
        tokio::spawn(async move {
            let result = client
                .set_schedule_enabled(&schedule_id, enabled)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::ScheduleToggleFinished {
                generation,
                schedule_id,
                result,
            });
        });
    }

    pub(super) fn finish_schedule_toggle(
        &mut self,
        generation: u64,
        schedule_id: String,
        result: Result<Schedule, String>,
    ) {
        let Some(expected) = self.schedules.toggle.finish(generation, &schedule_id) else {
            return;
        };
        let result = result.and_then(|schedule| {
            if schedule.id == schedule_id && schedule.enabled == Some(expected) {
                Ok(schedule)
            } else {
                Err("Invalid schedule toggle response".into())
            }
        });
        let row = self
            .schedules
            .schedules
            .iter_mut()
            .find(|row| row.id == schedule_id);
        match result {
            Ok(schedule) => {
                if let Some(row) = row {
                    *row = schedule;
                }
                self.refresh_schedule_catalog_after_change();
            }
            Err(error) if row.is_some() => {
                self.schedules.toggle_error = Some((schedule_id, error));
            }
            Err(_) => {}
        }
    }

    /// Drive the new-schedule form modal. On Enter (all fields filled) it POSTs
    /// create_schedule off the event loop and reloads the tab.
    pub(super) fn handle_schedule_form_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::ScheduleForm, key);
        let Some(form) = self.schedule_form.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::Cancel) => {
                self.schedule_form = None;
            }
            Some(ActionId::NextField) => {
                form.move_focus(1);
            }
            Some(ActionId::PreviousField) => {
                form.move_focus(-1);
            }
            Some(ActionId::NextTrigger) => {
                form.change_trigger(1);
            }
            Some(ActionId::PreviousTrigger) => {
                form.change_trigger(-1);
            }
            Some(ActionId::Backspace) => {
                if let Some(value) = form.current_mut() {
                    value.pop();
                    form.error = None;
                }
            }
            Some(ActionId::Activate) => {
                let project_id = self
                    .sessions
                    .sessions
                    .get(self.sessions.selected)
                    .and_then(|session| session.project_id.clone());
                let req = match form.request(project_id, Utc::now()) {
                    Ok(request) => request,
                    Err(error) => {
                        form.error = Some(error.to_string());
                        return;
                    }
                };
                self.schedule_form = None;
                if let Some(tx) = self.event_tx.clone() {
                    let client = self.client.clone();
                    tokio::spawn(async move {
                        let outcome = match client.create_schedule(req).await {
                            Ok(()) => Ok("Schedule created".to_string()),
                            Err(error) => Err(error.to_string()),
                        };
                        let _ = tx.send(AppEvent::ActionDone {
                            outcome,
                            reload_tab: true,
                            session_picker_epoch: None,
                        });
                    });
                }
            }
            _ => {
                if let (Some(character), Some(value)) = (text_character(key), form.current_mut()) {
                    value.push(character);
                    form.error = None;
                }
            }
        }
    }
}
