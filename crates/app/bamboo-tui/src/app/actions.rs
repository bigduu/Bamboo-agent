//! Resolve the keyboard owner before applying global, workspace or modal actions.
use super::*;

impl App {
    /// Whether an exclusive modal currently owns the keyboard. `F1`/Ctrl+`?`/
    /// Ctrl+L are gated on this so they can't stack a second overlay on top.
    pub(super) fn any_modal_open(&self) -> bool {
        self.serve_offer.is_some()
            || self.pending_question.is_some()
            || self.pending_delete.is_some()
            || self.pending_schedule_delete.is_some()
            || self.subagent_tree.is_some()
            || self.task_plan.is_some()
            || self.session_picker.is_some()
            || self.model_picker.is_some()
            || self.command_palette.is_some()
            || self.schedule_form.is_some()
            || self.schedule_rename.is_some()
            || self.schedule_cadence.is_some()
            || self.schedule_prompt.is_some()
            || self.schedule_runs.is_some()
            || self.schedule_sessions.is_some()
            || self.fence_copy_picker.is_some()
            || self.config_editor.is_some()
            || self.terminal_settings.is_some()
    }

    pub(super) fn pending_question_context(&self) -> ActionContext {
        match self.pending_question.as_ref() {
            Some(question) if question.inspecting => ActionContext::QuestionInspect,
            Some(question) if question.number_entry.is_some() => ActionContext::QuestionNumber,
            Some(question) if question.custom.is_some() => ActionContext::QuestionCustom,
            _ => ActionContext::QuestionOptions,
        }
    }

    fn session_picker_context(&self) -> ActionContext {
        match self.session_picker.as_ref().map(|picker| &picker.mode) {
            Some(SessionPickerMode::Rename { .. }) => ActionContext::SessionPickerRename,
            Some(SessionPickerMode::Pinning { .. }) => ActionContext::SessionPickerPinning,
            _ => ActionContext::SessionPickerBrowse,
        }
    }

    fn tab_context(&self) -> ActionContext {
        match self.tab {
            Tab::Chat if self.chat.focused_block.is_some() => ActionContext::ConversationBlock,
            Tab::Chat => ActionContext::Chat,
            Tab::Sessions => ActionContext::Sessions,
            Tab::Mcp => ActionContext::Mcp,
            Tab::Schedules => ActionContext::Schedules,
            Tab::Skills => ActionContext::Skills,
            Tab::Config if self.config.view == ConfigView::Permissions => {
                ActionContext::Permissions
            }
            Tab::Config => ActionContext::Config,
        }
    }

    /// Build the one authoritative precedence stack used by the resolver.
    /// The first context with a binding wins; global bindings are therefore
    /// fallbacks behind the visible modal, overlay, or focused widget.
    pub(super) fn active_action_contexts(&self) -> Vec<ActionContext> {
        let primary = if self.notifications_visible {
            ActionContext::Notifications
        } else if self.help_visible && !self.any_modal_open() {
            ActionContext::Help
        } else if self.serve_offer.is_some() {
            ActionContext::ServeOffer
        } else if self.pending_question.is_some() {
            self.pending_question_context()
        } else if self.permission_rule_confirm.is_some() {
            ActionContext::PermissionRuleConfirm
        } else if self.permission_delete.is_some() {
            ActionContext::PermissionDeleteConfirm
        } else if self.permission_mode_confirm.is_some() {
            ActionContext::PermissionModeConfirm
        } else if self.pending_delete.is_some() {
            ActionContext::SessionDeleteConfirm
        } else if self.pending_schedule_delete.is_some() {
            ActionContext::ScheduleDeleteConfirm
        } else if self.subagent_tree.is_some() {
            ActionContext::SubagentTree
        } else if self.task_plan.is_some() {
            ActionContext::TaskPlan
        } else if self.session_picker.is_some() {
            self.session_picker_context()
        } else if self.model_picker.is_some() {
            ActionContext::ModelPicker
        } else if self.command_palette.is_some() {
            ActionContext::CommandPalette
        } else if self.schedule_rename.is_some() {
            ActionContext::ScheduleRename
        } else if self.schedule_cadence.is_some() {
            ActionContext::ScheduleInterval
        } else if self.schedule_prompt.is_some() {
            ActionContext::SchedulePrompt
        } else if self.schedule_form.is_some() {
            ActionContext::ScheduleForm
        } else if self.schedule_sessions.is_some() {
            ActionContext::ScheduleSessions
        } else if self.schedule_runs.is_some() {
            ActionContext::ScheduleRuns
        } else if self.fence_copy_picker.is_some() {
            ActionContext::FenceCopyPicker
        } else if self.config_editor.is_some() {
            ActionContext::ConfigEditor
        } else if self.permission_editor.is_some() {
            ActionContext::PermissionEditor
        } else if self.terminal_settings.is_some() {
            ActionContext::TerminalSettings
        } else {
            self.tab_context()
        };

        let mut contexts = vec![primary];
        if primary == ActionContext::ConversationBlock {
            contexts.push(ActionContext::Chat);
        }
        if !self.any_modal_open()
            && !self.help_visible
            && !self.notifications_visible
            && self.tab != Tab::Chat
        {
            contexts.push(ActionContext::Navigation);
        }
        contexts.push(ActionContext::Global);
        contexts
    }

    pub(super) fn resolve_context_action(
        &mut self,
        context: ActionContext,
        key: KeyEvent,
    ) -> Option<ActionId> {
        self.resolve_action_in(&[context], key)
            .map(|(_, action)| action)
    }

    pub(super) fn resolve_action_in(
        &mut self,
        contexts: &[ActionContext],
        key: KeyEvent,
    ) -> Option<(ActionContext, ActionId)> {
        if let Some((routed_context, action)) = self.routed_action.take() {
            debug_assert!(contexts.contains(&routed_context));
            return contexts
                .contains(&routed_context)
                .then_some((routed_context, action));
        }
        match self.keymap.resolve(
            contexts,
            &mut self.pending_key_sequence,
            key,
            std::time::Instant::now(),
        ) {
            KeyResolution::Action { context, action } => Some((context, action)),
            KeyResolution::Pending(message) | KeyResolution::Cancelled(message) => {
                self.status_message = message;
                None
            }
            KeyResolution::NoMatch => None,
        }
    }

    /// State-dependent availability shared by direct shortcuts and built-in
    /// command-palette entries. Focus ownership is checked separately because
    /// the palette itself is an exclusive modal.
    pub(super) fn action_disabled_reason(&self, action: ActionId) -> Option<&'static str> {
        match action.availability() {
            ActionAvailability::Always => None,
            ActionAvailability::Chat if self.tab != Tab::Chat => {
                Some("Switch to Chat before using this action")
            }
            ActionAvailability::Chat
                if action == ActionId::OpenParentSession && self.parent_session_id().is_none() =>
            {
                Some("The active session has no parent")
            }
            ActionAvailability::ActiveRun if !self.chat.streaming => Some("No active run to stop"),
            _ => None,
        }
    }

    fn global_focus_disabled_reason(&self, action: ActionId) -> Option<&'static str> {
        (self.any_modal_open()
            && !matches!(action, ActionId::QuitOrStop | ActionId::ShowNotifications))
        .then_some("Close the active dialog before using this action")
    }

    fn surface_disabled_action(&mut self, action: ActionId, reason: &str) {
        let message = format!("{} — {reason}", action.label());
        if let Some(question) = self.pending_question.as_mut() {
            question.error = Some(message.clone());
        } else if let Some(rename) = self.schedule_rename.as_mut() {
            rename.error = Some(message.clone());
        } else if let Some(cadence) = self.schedule_cadence.as_mut() {
            cadence.error = Some(message.clone());
        } else if let Some(editor) = self.schedule_prompt.as_mut() {
            editor.error = Some(message.clone());
        } else if let Some(form) = self.schedule_form.as_mut() {
            form.error = Some(message.clone());
        } else if let Some(editor) = self.config_editor.as_mut() {
            editor.error = Some(message.clone());
        } else if let Some(editor) = self.permission_editor.as_mut() {
            editor.error = Some(message.clone());
        } else if let Some(confirm) = self.permission_delete.as_mut() {
            confirm.error = Some(message.clone());
        } else if let Some(confirm) = self.permission_mode_confirm.as_mut() {
            confirm.error = Some(message.clone());
        } else if let Some(palette) = self.command_palette.as_mut() {
            palette.error = Some(message.clone());
        } else if let Some(picker) = self.model_picker.as_mut() {
            picker.error = Some(message.clone());
        } else if let Some(picker) = self.session_picker.as_mut() {
            picker.error = Some(message.clone());
        } else if let Some(tree) = self.subagent_tree.as_mut() {
            tree.error = Some(message.clone());
        } else if self.task_plan.is_some() {
            self.chat.task_progress.error = Some(message.clone());
        }
        self.status_message = message;
    }

    /// Resolve and dispatch one key. Raw key semantics live only in the
    /// keymap normalizer and focused text-widget fallbacks below.
    pub(super) fn handle_key(&mut self, key: KeyEvent) {
        if key.kind == KeyEventKind::Release {
            return;
        }
        self.normalize_conversation_focus();
        let contexts = self.active_action_contexts();
        let primary = contexts[0];
        let resolution = self.keymap.resolve(
            &contexts,
            &mut self.pending_key_sequence,
            key,
            std::time::Instant::now(),
        );
        match resolution {
            KeyResolution::Pending(message) | KeyResolution::Cancelled(message) => {
                self.status_message = message;
            }
            KeyResolution::NoMatch => {
                self.dispatch_context_key(primary, None, key);
            }
            KeyResolution::Action { context, action } => {
                if key.kind == KeyEventKind::Repeat && !action.repeatable() {
                    return;
                }
                let disabled_reason = self.action_disabled_reason(action).or_else(|| {
                    (context == ActionContext::Global)
                        .then(|| self.global_focus_disabled_reason(action))
                        .flatten()
                });
                if let Some(reason) = disabled_reason {
                    self.surface_disabled_action(action, reason);
                } else if context == ActionContext::Global {
                    self.handle_global_action(action);
                } else if context == ActionContext::Navigation {
                    self.handle_navigation_action(action);
                } else {
                    self.dispatch_context_key(context, Some(action), key);
                }
            }
        }
    }

    pub(super) fn handle_global_action(&mut self, action: ActionId) {
        match action {
            ActionId::QuitOrStop if self.chat.streaming => self.stop_streaming(),
            ActionId::QuitOrStop => self.running = false,
            ActionId::ShowHelp => {
                self.notifications_visible = false;
                self.help_visible = true;
                self.help_scroll = 0;
            }
            ActionId::ShowNotifications => {
                self.help_visible = false;
                self.notifications_visible = true;
                self.notification_scroll = 0;
                self.unseen_alerts = 0;
            }
            ActionId::OpenCommandPalette => {
                self.open_command_palette(CommandPaletteTrigger::Global)
            }
            ActionId::NewSession => self.new_session(),
            ActionId::ReopenPendingQuestion => self.reopen_pending_question(),
            ActionId::OpenModelPicker => self.open_model_picker(),
            ActionId::OpenSessionPicker => self.open_session_picker(),
            ActionId::OpenParentSession => {
                if let Some(parent) = self.parent_session_id().map(str::to_string) {
                    self.resume_session(parent);
                }
            }
            ActionId::OpenSubagentTree => self.open_subagent_tree(),
            ActionId::OpenTaskPlan => self.open_task_plan(),
            ActionId::StopRun => self.stop_streaming(),
            ActionId::ToggleDetails => self.toggle_conversation_details(),
            ActionId::OpenTerminalSettings => {
                self.terminal_settings = Some(SettingsMenu::default());
            }
            ActionId::OpenChatTab => self.open_tab(Tab::Chat),
            ActionId::OpenSessionsTab => self.open_tab(Tab::Sessions),
            ActionId::OpenMcpTab => self.open_tab(Tab::Mcp),
            ActionId::OpenSkillsTab => self.open_tab(Tab::Skills),
            ActionId::OpenConfigTab => self.open_tab(Tab::Config),
            ActionId::OpenPermissionPolicy => self.open_permission_policy(),
            ActionId::TogglePermissionBypass => self.begin_permission_mode_toggle(),
            ActionId::OpenSchedulesTab => self.open_tab(Tab::Schedules),
            ActionId::NextTab => self.open_tab(self.tab.next()),
            ActionId::PreviousTab => self.open_tab(self.tab.prev()),
            _ => {}
        }
    }

    fn open_tab(&mut self, tab: Tab) {
        self.set_tab(tab);
        self.load_tab_data();
    }

    pub(super) fn set_tab(&mut self, tab: Tab) {
        if self.tab == Tab::Sessions && tab != Tab::Sessions {
            self.sessions.loop_lookup = None;
        }
        self.tab = tab;
    }

    pub(crate) fn workspace_controls_enabled(&self) -> bool {
        self.running && self.active_action_contexts()[0] == self.tab_context()
    }

    pub(super) fn chat_composer_focused(&self) -> bool {
        self.active_action_contexts()[0] == ActionContext::Chat
    }

    pub(super) fn cron_editor_focused(&self) -> bool {
        self.schedule_cadence
            .as_ref()
            .is_some_and(|editor| matches!(editor.kind, ScheduleCadenceKind::CronExpression))
            && self.active_action_contexts()[0] == ActionContext::ScheduleInterval
    }

    pub(super) fn wants_bracketed_paste(&self) -> bool {
        self.chat_composer_focused() || self.cron_editor_focused()
    }

    pub(crate) fn workspace_context_id(&self) -> u64 {
        self.chat.context_id
    }

    pub(crate) fn parent_session_id(&self) -> Option<&str> {
        let session_id = self.chat.session_id.as_deref()?;
        self.chat
            .parent_session_id
            .as_deref()
            .filter(|parent| !parent.trim().is_empty() && *parent != session_id)
    }

    pub(crate) fn has_visible_subagents(&self) -> bool {
        self.chat.parent_terminal_pending
            || !self.chat.sub_agents.is_empty()
            || self
                .chat
                .messages
                .iter()
                .any(|message| !message.sub_agents.is_empty())
    }

    pub(super) fn handle_workspace_action(&mut self, press: WorkspaceAction) {
        if !self.workspace_controls_enabled()
            || press.tab != self.tab
            || press.context_id != self.workspace_context_id()
        {
            return;
        }
        if self.action_disabled_reason(press.action).is_none() {
            self.pending_key_sequence = None;
            if press.action == ActionId::SendMessage && self.tab == Tab::Chat {
                self.submit_chat_draft();
            } else {
                self.handle_global_action(press.action);
            }
        }
    }

    fn handle_terminal_settings_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::TerminalSettings, key);
        let Some(settings) = self.terminal_settings.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::NavigateUp) => settings.move_selection(-1),
            Some(ActionId::NavigateDown) => settings.move_selection(1),
            Some(ActionId::Activate) => {
                let setting = settings.selected();
                self.activate_terminal_setting(setting);
            }
            Some(ActionId::Cancel) => self.terminal_settings = None,
            _ => {}
        }
    }

    pub(super) fn activate_terminal_setting(&mut self, setting: TerminalSetting) {
        use crate::theme::ThemePalette;
        match setting {
            TerminalSetting::Appearance => self.set_theme(match self.theme {
                ThemePalette::TrueColor => ThemePalette::Light,
                ThemePalette::Light => ThemePalette::System,
                ThemePalette::System => ThemePalette::NoColor,
                ThemePalette::NoColor => ThemePalette::TrueColor,
            }),
            TerminalSetting::ToolDetails => self.toggle_default_tool_details(),
            TerminalSetting::KeyHints => self.workspace_hints = !self.workspace_hints,
            TerminalSetting::MermaidGlyphs => {
                self.mermaid_glyphs = match self.mermaid_glyphs {
                    MermaidGlyphs::Unicode => MermaidGlyphs::Ascii,
                    MermaidGlyphs::Ascii => MermaidGlyphs::Unicode,
                };
            }
            TerminalSetting::ServerConfig => {
                self.terminal_settings = None;
                self.config.view = ConfigView::Raw;
                self.open_tab(Tab::Config);
            }
            TerminalSetting::Permissions => {
                self.terminal_settings = None;
                self.open_permission_policy();
            }
        }
    }

    fn handle_navigation_action(&mut self, action: ActionId) {
        let index = match action {
            ActionId::SwitchTab1 => Some(0),
            ActionId::SwitchTab2 => Some(1),
            ActionId::SwitchTab3 => Some(2),
            ActionId::SwitchTab4 => Some(3),
            ActionId::SwitchTab5 => Some(4),
            ActionId::SwitchTab6 => Some(5),
            ActionId::ShowHelp => {
                self.help_visible = true;
                self.help_scroll = 0;
                None
            }
            _ => None,
        };
        if let Some(index) = index {
            self.open_tab(Tab::from_index(index).unwrap_or(self.tab));
        }
    }

    fn dispatch_context_key(
        &mut self,
        context: ActionContext,
        action: Option<ActionId>,
        key: KeyEvent,
    ) {
        self.routed_action = action.map(|action| (context, action));
        match context {
            ActionContext::Help => self.handle_help_key(key),
            ActionContext::Notifications => self.handle_notifications_key(key),
            ActionContext::ServeOffer => self.handle_serve_offer_key(key),
            ActionContext::QuestionOptions
            | ActionContext::QuestionCustom
            | ActionContext::QuestionNumber
            | ActionContext::QuestionInspect => self.handle_question_key(key),
            ActionContext::SessionDeleteConfirm => self.handle_delete_confirm_key(key),
            ActionContext::ScheduleDeleteConfirm => self.handle_schedule_delete_confirm_key(key),
            ActionContext::PermissionDeleteConfirm => {
                self.handle_permission_delete_confirm_key(key)
            }
            ActionContext::PermissionRuleConfirm => self.handle_permission_rule_confirm_key(key),
            ActionContext::PermissionModeConfirm => self.handle_permission_mode_confirm_key(key),
            ActionContext::SubagentTree => self.handle_subagent_tree_key(key),
            ActionContext::TaskPlan => self.handle_task_plan_key(key),
            ActionContext::SessionPickerBrowse
            | ActionContext::SessionPickerRename
            | ActionContext::SessionPickerPinning => self.handle_session_picker_key(key),
            ActionContext::ModelPicker => self.handle_model_picker_key(key),
            ActionContext::CommandPalette => self.handle_command_palette_key(key),
            ActionContext::ScheduleRename => self.handle_schedule_rename_key(key),
            ActionContext::ScheduleInterval => self.handle_schedule_cadence_key(key),
            ActionContext::SchedulePrompt => self.handle_schedule_prompt_key(key),
            ActionContext::ScheduleForm => self.handle_schedule_form_key(key),
            ActionContext::ScheduleRuns => self.handle_schedule_runs_key(key),
            ActionContext::ScheduleSessions => self.handle_schedule_sessions_key(key),
            ActionContext::FenceCopyPicker => {
                self.handle_fence_copy_picker_key(key, copy_via_osc52)
            }
            ActionContext::ConfigEditor => self.handle_config_editor_key(key),
            ActionContext::PermissionEditor => self.handle_permission_editor_key(key),
            ActionContext::TerminalSettings => self.handle_terminal_settings_key(key),
            ActionContext::Chat | ActionContext::ConversationBlock => self.handle_chat_key(key),
            ActionContext::Sessions => self.handle_sessions_key(key),
            ActionContext::Mcp => self.handle_mcp_key(key),
            ActionContext::Schedules => self.handle_schedules_key(key),
            ActionContext::Skills => self.handle_skills_key(key),
            ActionContext::Config => self.handle_config_key(key),
            ActionContext::Permissions => self.handle_permissions_key(key),
            ActionContext::Global | ActionContext::Navigation => {}
        }
        self.routed_action = None;
    }

    fn handle_help_key(&mut self, key: KeyEvent) {
        let Some(action) = self.resolve_context_action(ActionContext::Help, key) else {
            return;
        };
        let max = self.help_max_scroll.get();
        match action {
            ActionId::NavigateUp => self.help_scroll = self.help_scroll.saturating_sub(1),
            ActionId::NavigateDown => {
                self.help_scroll = self.help_scroll.saturating_add(1).min(max)
            }
            ActionId::PageUp => self.help_scroll = self.help_scroll.saturating_sub(10),
            ActionId::PageDown => self.help_scroll = self.help_scroll.saturating_add(10).min(max),
            ActionId::JumpFirst => self.help_scroll = 0,
            ActionId::JumpLast => self.help_scroll = max,
            ActionId::Cancel => self.help_visible = false,
            _ => {}
        }
    }

    pub(super) fn handle_notifications_key(&mut self, key: KeyEvent) {
        let Some(action) = self.resolve_context_action(ActionContext::Notifications, key) else {
            return;
        };
        let max = self.notification_max_scroll.get();
        match action {
            ActionId::NavigateUp => {
                self.notification_scroll = self.notification_scroll.saturating_sub(1)
            }
            ActionId::NavigateDown => {
                self.notification_scroll = self.notification_scroll.saturating_add(1).min(max)
            }
            ActionId::PageUp => {
                self.notification_scroll = self.notification_scroll.saturating_sub(10)
            }
            ActionId::PageDown => {
                self.notification_scroll = self.notification_scroll.saturating_add(10).min(max)
            }
            ActionId::JumpFirst => self.notification_scroll = 0,
            ActionId::JumpLast => self.notification_scroll = max,
            ActionId::Activate => {
                let session_id = self
                    .notifications
                    .iter()
                    .rev()
                    .find_map(|notification| notification.session_id.clone());
                if let Some(session_id) = session_id {
                    self.notifications_visible = false;
                    if session_id.starts_with("@local:") {
                        if !self.activate_cached_session(&session_id) {
                            self.status_message =
                                "The originating local chat is no longer cached".to_string();
                        }
                    } else {
                        self.resume_session(session_id);
                    }
                } else {
                    self.status_message = "No background-session notification to open".to_string();
                }
            }
            ActionId::Cancel => self.notifications_visible = false,
            _ => {}
        }
    }
}
