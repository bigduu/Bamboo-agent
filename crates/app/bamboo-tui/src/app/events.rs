//! Handle every input and completion explicitly, including arrivals while the window is small.
use super::tab_results::finish_load;
use super::*;

impl App {
    fn handle_paste(&mut self, text: &str) {
        if self.active_action_contexts().first() == Some(&ActionContext::SchedulePrompt) {
            self.pending_key_sequence = None;
            if !self.schedule_prompt_is_saving() {
                if let Some(editor) = self.schedule_prompt.as_mut() {
                    editor.textarea.insert_str(text);
                    editor.error = None;
                }
            }
        } else if self.cron_editor_focused() {
            self.paste_cron_expression(text);
        } else if self.chat_composer_focused() {
            self.pending_key_sequence = None;
            self.insert_composer_text(text);
        }
    }

    pub(super) fn handle_event_current(&mut self, event: AppEvent) {
        let compact = crate::ui::terminal_too_small(self.terminal_width, self.terminal_height);
        match event {
            AppEvent::Resize(width, height) => {
                self.terminal_width = width;
                self.terminal_height = height;
            }
            // The compact warning hides the controls. Keep processing all
            // background updates, including loads and mutation completions.
            AppEvent::Key(key) if compact => {
                if key.kind == KeyEventKind::Press
                    && self.resolve_context_action(ActionContext::Global, key)
                        == Some(ActionId::QuitOrStop)
                {
                    self.running = false;
                }
            }
            AppEvent::Paste(_) | AppEvent::Mouse(_) | AppEvent::WorkspaceAction(_) if compact => {}
            AppEvent::Key(key) => self.handle_key(key),
            AppEvent::Paste(text) => self.handle_paste(&text),
            AppEvent::ClipboardRead { result, .. } => self.finish_clipboard_paste(result),
            AppEvent::Mouse(mouse) => self.handle_mouse(mouse),
            AppEvent::WorkspaceAction(action) => self.handle_workspace_action(action),
            AppEvent::SessionsLoaded {
                observation_epoch,
                result,
            } => self.on_sessions_loaded(observation_epoch, result),
            AppEvent::SelectedSessionLoopStatusLoaded {
                generation,
                session_id,
                result,
            } => self.on_selected_session_loop_status_loaded(generation, session_id, result),
            AppEvent::McpServersLoaded(result) => {
                let tab = &mut self.mcp;
                if let Some(servers) = finish_load(&mut tab.loading, &mut tab.error, result) {
                    tab.selected = tab.selected.min(servers.len().saturating_sub(1));
                    tab.servers = servers;
                }
            }
            AppEvent::McpToolsLoaded(result) => {
                let tab = &mut self.mcp;
                if let Some(tools) = finish_load(&mut tab.loading, &mut tab.error, result) {
                    tab.tools = tools;
                }
            }
            AppEvent::SchedulesLoaded { generation, result } => {
                let tab = &mut self.schedules;
                if tab.loading && tab.catalog_generation == generation {
                    if let Some(schedules) = finish_load(&mut tab.loading, &mut tab.error, result) {
                        tab.install_catalog(schedules);
                    }
                }
            }
            AppEvent::ScheduleToggleFinished {
                generation,
                schedule_id,
                result,
            } => {
                self.finish_schedule_toggle(generation, schedule_id, result);
            }
            AppEvent::ScheduleRenameFinished {
                generation,
                schedule_id,
                result,
            } => {
                self.finish_schedule_rename(generation, schedule_id, result);
            }
            AppEvent::ScheduleCadenceFinished {
                generation,
                schedule_id,
                result,
            } => {
                self.finish_schedule_cadence(generation, schedule_id, result);
            }
            AppEvent::SchedulePromptFinished {
                generation,
                schedule_id,
                result,
            } => {
                self.finish_schedule_prompt(generation, schedule_id, result);
            }
            AppEvent::SkillsLoaded(result) => {
                let tab = &mut self.skills;
                if let Some(skills) = finish_load(&mut tab.loading, &mut tab.error, result) {
                    tab.skills = skills;
                }
            }
            AppEvent::ConfigLoaded(result) => {
                let tab = &mut self.config;
                if let Some(config) = finish_load(&mut tab.loading, &mut tab.error, result) {
                    tab.config = Some(config);
                }
            }
            AppEvent::PermissionPolicyLoaded { epoch, result } => {
                self.on_permission_policy_loaded(epoch, result)
            }
            AppEvent::PermissionRuleSaved { epoch, result } => {
                self.on_permission_rule_saved(epoch, result)
            }
            AppEvent::PermissionRuleDeleted { rule_id, result } => {
                self.on_permission_rule_deleted(rule_id, result)
            }
            AppEvent::PermissionDiagnosed { epoch, result } => {
                self.on_permission_diagnosed(epoch, result)
            }
            AppEvent::PermissionModeLoaded {
                epoch,
                session_id,
                result,
            } => self.on_permission_mode_loaded(epoch, session_id, result),
            AppEvent::PermissionModePatched {
                epoch,
                session_id,
                result,
            } => self.on_permission_mode_patched(epoch, session_id, result),
            AppEvent::ChildApprovalSnapshotLoaded {
                epoch,
                session_id,
                result,
            } => self.on_child_approval_snapshot_loaded(epoch, session_id, result),
            AppEvent::ScheduleRunsLoaded {
                request_id,
                schedule_id,
                result,
            } => {
                self.update_schedule_runs(request_id, &schedule_id, |pane| pane.finish_load(result))
            }
            AppEvent::ScheduleRunCancellationFinished {
                request_id,
                schedule_id,
                run_id,
                result,
            } => self.update_schedule_runs(request_id, &schedule_id, |pane| {
                pane.finish_cancellation(run_id, result)
            }),
            AppEvent::ScheduleSessionsLoaded {
                request_id,
                schedule_id,
                result,
            } => self.on_schedule_sessions_loaded(request_id, &schedule_id, result),
            AppEvent::ActionDone {
                outcome,
                reload_tab,
                session_picker_epoch,
            } => self.on_action_done(outcome, reload_tab, session_picker_epoch),
            AppEvent::SessionDeleted {
                session_id,
                result,
                session_picker_epoch,
            } => self.on_session_deleted(session_id, result, session_picker_epoch),
            AppEvent::ScheduleDeleted {
                schedule_id,
                result,
            } => self.on_schedule_deleted(&schedule_id, result),
            AppEvent::ChatStarted {
                context_id: _,
                turn_id,
                result,
            } => self.on_chat_started(turn_id, result),
            AppEvent::LoopChatFinished {
                context_id: _,
                session_id,
                message,
                result,
            } => self.on_loop_chat_finished(session_id, message, result),
            AppEvent::SessionLoopDiscovered {
                context_id: _,
                session_id,
                token,
                record,
            } => {
                if self.chat.session_id.as_deref() == Some(session_id.as_str())
                    && self.chat.loop_discovery_token.as_deref() == Some(token.as_str())
                {
                    self.update_loop_watch(Some(&record));
                }
            }
            AppEvent::SessionLoopObserved {
                context_id: _,
                session_id,
                watch_token,
                stream_epoch,
                result,
            } => self.handle_loop_observation(session_id, watch_token, stream_epoch, result),
            AppEvent::QueuedChatQuestion {
                session_id,
                local_input,
                input,
                pending,
                ..
            } => self.on_queued_chat_question(session_id, local_input, input, &pending),
            AppEvent::QueuedChatReply {
                session_id,
                local_input,
                result,
                ..
            } => self.on_queued_chat_reply(&session_id, &local_input, result),
            AppEvent::ChatTurnHistory {
                session_id,
                local_input,
                rows,
                ..
            } => {
                if self.chat.session_id.as_deref() == Some(&session_id) {
                    self.reconcile_turn_history(&local_input, rows);
                }
            }
            AppEvent::StopFinished {
                session_id,
                turn_id,
                stream_epoch,
                result,
            } => self.on_stop_finished(session_id, turn_id, stream_epoch, result),
            AppEvent::SkillDetailLoaded(r) => match r {
                Ok(detail) => {
                    self.skills.detail = Some(detail);
                    self.skills.error = None;
                }
                Err(e) => self.skills.error = Some(e),
            },
            AppEvent::SessionOpened {
                session_id,
                epoch,
                result,
            } => self.on_session_opened(session_id, epoch, result),
            AppEvent::TaskPlanSnapshotLoaded {
                epoch,
                session_id,
                plan_revision,
                result,
            } => self.on_task_plan_snapshot_loaded(epoch, session_id, plan_revision, result),
            AppEvent::BackgroundSessionStatusesLoaded {
                epoch,
                observation_epoch,
                results,
            } => {
                self.apply_background_statuses(epoch, observation_epoch, results);
            }
            AppEvent::PendingQuestionChecked {
                session_id,
                epoch,
                result,
            } => self.on_pending_question_checked(session_id, epoch, result),
            AppEvent::PendingQuestionReconciled {
                session_id,
                epoch,
                reconcile_epoch,
                result,
            } => self.on_pending_question_reconciled(session_id, epoch, reconcile_epoch, result),
            AppEvent::PendingQuestionRefreshed {
                session_id,
                epoch,
                identity,
                result,
            } => self.on_pending_question_refreshed(session_id, epoch, identity, result),
            AppEvent::AnswerSubmitted {
                epoch,
                identity,
                answer,
                result,
            } => self.on_answer_submitted(epoch, identity, answer, result),
            AppEvent::CommandCatalogLoaded {
                epoch,
                session_id,
                result,
            } => self.on_command_catalog_loaded(epoch, session_id, result),
            AppEvent::CommandResolved {
                epoch,
                session_id,
                command_key,
                result,
            } => self.on_command_resolved(epoch, session_id, command_key, result),
            AppEvent::CatalogLoaded {
                epoch,
                session_id,
                result,
                session,
            } => self.on_catalog_loaded(epoch, session_id, result, session),
            AppEvent::ModelPatched {
                epoch,
                session_id,
                model,
                reasoning_effort,
                result,
            } => self.on_model_patched(epoch, session_id, model, reasoning_effort, result),
            AppEvent::SessionPickerPageLoaded {
                epoch,
                offset,
                observation_epoch,
                result,
            } => self.on_session_picker_page_loaded(epoch, offset, observation_epoch, result),
            AppEvent::SubagentTreeRootLoaded {
                epoch,
                active_session_id,
                result,
            } => self.on_subagent_tree_root_loaded(epoch, active_session_id, result),
            AppEvent::SubagentTreePageLoaded {
                epoch,
                offset,
                result,
            } => self.on_subagent_tree_page_loaded(epoch, offset, result),
            AppEvent::SessionPickerVersionLoaded {
                epoch,
                session_id,
                intent,
                result,
            } => self.on_session_picker_version_loaded(epoch, session_id, intent, result),
            AppEvent::SessionPickerPatched {
                epoch,
                session_id,
                intent,
                result,
            } => self.on_session_picker_patched(epoch, session_id, intent, result),
            AppEvent::LocalServerReady(result) => self.on_local_server_ready(result),
        }
    }

    fn on_local_server_ready(&mut self, result: crate::event::Loaded<u32>) {
        match result {
            Ok(pid) => {
                self.connected = true;
                self.notify(
                    NoticeLevel::Info,
                    format!("Local server started (pid {pid})"),
                );
                self.load_tab_data();
                // The `--session-id` startup resume (in `run`) ran while
                // disconnected and so left `chat.session_id` set but
                // `chat.messages` empty — retry it now that the server is up.
                if self.chat.messages.is_empty() {
                    if let Some(session_id) = self.chat.session_id.clone() {
                        self.resume_session(session_id);
                    }
                }
            }
            Err(e) => {
                self.notify(
                    NoticeLevel::Error,
                    format!("Local server failed to start: {e}"),
                );
                if let Some(mut child) = self.spawned_server.take() {
                    let _ = child.start_kill();
                }
                self.connected = false;
            }
        }
    }
}
