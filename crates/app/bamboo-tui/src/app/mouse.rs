//! Mouse ownership is ordered. A modal consumes its events even on a miss.
use super::*;
use crate::components::left_click;
use crossterm::event::{MouseButton, MouseEvent, MouseEventKind};

/// A one-row click target. The right edge is exclusive even at u16::MAX.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RowHitbox<T> {
    pub x: u16,
    pub y: u16,
    pub width: u16,
    pub target: T,
}

impl<T> RowHitbox<T> {
    fn contains(&self, column: u16, row: u16) -> bool {
        row == self.y && (self.x..self.x.saturating_add(self.width)).contains(&column)
    }
}

fn wheel(kind: MouseEventKind) -> Option<i32> {
    match kind {
        MouseEventKind::ScrollUp => Some(-3),
        MouseEventKind::ScrollDown => Some(3),
        _ => None,
    }
}

fn scroll_overlay(offset: &mut u16, max: u16, kind: MouseEventKind) {
    match wheel(kind) {
        Some(delta) if delta < 0 => *offset = offset.saturating_sub(delta.unsigned_abs() as u16),
        Some(delta) => *offset = offset.saturating_add(delta as u16).min(max),
        None => {}
    }
}

impl ModelPicker {
    fn handle_mouse(&mut self, mouse: MouseEvent) -> Option<CatalogModel> {
        if self.loading || self.applying {
            return None;
        }
        if let Some(delta) = wheel(mouse.kind) {
            self.selected = scroll_selection(self.selected, self.visible.len(), delta);
            self.mouse_pressed = None;
            return None;
        }
        let target = left_click(mouse.kind, &mut self.mouse_pressed, || {
            self.hitboxes
                .borrow()
                .iter()
                .find(|hitbox| hitbox.contains(mouse.column, mouse.row))
                .map(|hitbox| hitbox.target.clone())
        })?;
        match target {
            ModelPickerHitboxKind::Model(model_index) => {
                self.selected = self
                    .visible
                    .iter()
                    .position(|candidate| *candidate == model_index)?;
                self.error = None;
            }
            ModelPickerHitboxKind::Reasoning(effort) => self.set_reasoning_effort(effort),
            ModelPickerHitboxKind::Apply => return self.selected_model().cloned(),
        }
        None
    }
}

impl CommandPalette {
    fn handle_mouse(&mut self, mouse: MouseEvent) -> bool {
        if self.resolving_key.is_some() {
            return false;
        }
        if let Some(delta) = wheel(mouse.kind) {
            self.selected = scroll_selection(self.selected, self.visible.len(), delta);
            self.mouse_pressed_item = None;
            return false;
        }
        let Some(index) = left_click(mouse.kind, &mut self.mouse_pressed_item, || {
            self.hitboxes
                .borrow()
                .iter()
                .find(|hitbox| hitbox.contains(mouse.column, mouse.row))
                .map(|hitbox| hitbox.index)
        }) else {
            return false;
        };
        self.selected = index.min(self.visible.len().saturating_sub(1));
        true
    }
}

impl ActiveQuestion {
    fn scroll_options(&mut self, delta: i32) {
        if self.inspecting {
            self.scroll_inspector(delta as i16);
            return;
        }
        let (selected, len) = match &mut self.kind {
            ActiveQuestionKind::Permission(permission) => match permission.stage {
                PermissionStage::Matcher(_) => (
                    &mut permission.matcher_selected,
                    permission.request.suggested_matchers.len(),
                ),
                PermissionStage::Decision | PermissionStage::GlobalConfirm { .. } => (
                    &mut self.selected,
                    permission.request.allowed_decisions.len(),
                ),
            },
            _ if self.custom.is_none() && !self.options.is_empty() => {
                (&mut self.selected, self.options.len())
            }
            _ => return,
        };
        *selected = scroll_selection(*selected, len, delta);
        self.error = None;
    }

    fn clicked_option(&mut self, mouse: MouseEvent) -> Option<usize> {
        if self.submitting {
            return None;
        }
        if let Some(delta) = wheel(mouse.kind) {
            // Unlike the pickers a question keeps its pressed option while scrolling.
            self.scroll_options(delta);
            return None;
        }
        left_click(mouse.kind, &mut self.mouse_pressed_option, || {
            if self.inspecting || self.custom.is_some() || self.number_entry.is_some() {
                return None;
            }
            self.option_hitboxes
                .borrow()
                .iter()
                .find(|hitbox| hitbox.contains(mouse.column, mouse.row))
                .map(|hitbox| hitbox.target)
        })
    }
}

impl App {
    fn handle_question_mouse(&mut self, mouse: MouseEvent) {
        let Some(question) = self.pending_question.as_mut() else {
            return;
        };
        let Some(index) = question.clicked_option(mouse) else {
            return;
        };
        // Changing selection on press can recenter a long list and move the
        // hitboxes before release. Typed prompts never submit display labels.
        question.error = None;
        match &mut question.kind {
            ActiveQuestionKind::Clarification => {
                question.selected = index;
                if let Some(answer) = question.options.get(index).cloned() {
                    self.submit_question(QuestionSubmission::Clarification(answer));
                }
            }
            ActiveQuestionKind::Permission(permission) => {
                match permission.stage {
                    PermissionStage::Matcher(_) => permission.matcher_selected = index,
                    PermissionStage::Decision | PermissionStage::GlobalConfirm { .. } => {
                        question.selected = index
                    }
                }
                self.handle_permission_question_action(Some(ActionId::Activate));
            }
            ActiveQuestionKind::ChildApproval(_) => {
                question.selected = index;
                self.handle_child_approval_action(Some(ActionId::Activate));
            }
            ActiveQuestionKind::PermissionUnavailable { .. } => {}
        }
    }

    // A delete confirmation, for example, must not let the wheel move
    // the session row hidden behind it.
    fn modal_blocks_mouse(&self) -> bool {
        use ActionContext::*;
        self.open_dialogs().any(|context| {
            matches!(
                context,
                ServeOffer
                    | PermissionRuleConfirm
                    | PermissionDeleteConfirm
                    | PermissionModeConfirm
                    | SessionDeleteConfirm
                    | ScheduleDeleteConfirm
                    | ScheduleRename
                    | ScheduleInterval
                    | SchedulePrompt
                    | ScheduleForm
                    | ScheduleSessions
                    | ScheduleRuns
                    | ConfigEditor
                    | PermissionEditor
            )
        })
    }

    /// Route a gesture to the topmost receiver. A modal can consume it even
    /// when it has no action for that button or wheel direction.
    pub(super) fn handle_mouse(&mut self, mouse: MouseEvent) {
        if self.chat.pressed_block.is_some() && !self.workspace_controls_enabled() {
            self.chat.pressed_block = None;
        }
        if self.chat.pressed_attachment_remove.is_some()
            && (self.tab != Tab::Chat || !self.workspace_controls_enabled())
        {
            self.chat.pressed_attachment_remove = None;
        }
        if self.notifications_visible {
            scroll_overlay(
                &mut self.notification_scroll,
                self.notification_max_scroll.get(),
                mouse.kind,
            );
            return;
        }
        if self.help_visible && !self.any_modal_open() {
            scroll_overlay(
                &mut self.help_scroll,
                self.help_max_scroll.get(),
                mouse.kind,
            );
            return;
        }
        if self.pending_question.is_some() {
            self.handle_question_mouse(mouse);
            return;
        }
        if self.modal_blocks_mouse() {
            return;
        }
        if let Some(tree) = self.subagent_tree.as_mut() {
            if let Some(id) = tree.session_rows.handle_mouse(mouse) {
                self.open_subagent_session(id);
            } else if let Some(delta) = wheel(mouse.kind) {
                tree.move_selection(delta as isize);
            }
            return;
        }
        if let Some(picker) = self.session_picker.as_mut() {
            if picker.edit.is_none() {
                if let Some(id) = picker.session_rows.handle_mouse(mouse) {
                    self.close_session_picker();
                    self.resume_session(id);
                } else if let Some(delta) = wheel(mouse.kind) {
                    picker.selected =
                        scroll_selection(picker.selected, picker.visible.len(), delta);
                    picker.selection_touched = true;
                }
            }
            return;
        }
        if let Some(settings) = self.terminal_settings.as_mut() {
            if let Some(setting) = settings.handle_mouse(mouse) {
                self.activate_terminal_setting(setting);
            }
            return;
        }
        if let Some(picker) = self.model_picker.as_mut() {
            if let Some(model) = picker.handle_mouse(mouse) {
                self.apply_model(model);
            }
            return;
        }
        if let Some(palette) = self.command_palette.as_mut() {
            if palette.handle_mouse(mouse) {
                self.activate_command_palette_selection();
            }
            return;
        }
        if self.fence_copy_picker.is_some() {
            if !self.fence_copy_picker_matches_reply() {
                self.fence_copy_picker = None;
            } else if let (Some(picker), Some(delta)) =
                (&mut self.fence_copy_picker, wheel(mouse.kind))
            {
                picker.move_vertical(delta as isize);
            }
            return;
        }
        if self.tab == Tab::Chat && self.workspace_controls_enabled() {
            self.handle_transcript_mouse(mouse);
        }
        if let Some(delta) = wheel(mouse.kind) {
            self.scroll_tab(delta);
        }
    }

    fn handle_transcript_mouse(&mut self, mouse: MouseEvent) {
        match mouse.kind {
            MouseEventKind::Down(MouseButton::Left) => {
                self.chat.pressed_attachment_remove =
                    self.attachment_remove_at(mouse.column, mouse.row);
                self.chat.pressed_block = if self.chat.pressed_attachment_remove.is_none() {
                    self.transcript_block_at(mouse.column, mouse.row)
                } else {
                    None
                };
            }
            MouseEventKind::Up(MouseButton::Left) => {
                if let Some(pressed) = self.chat.pressed_attachment_remove.take() {
                    if self
                        .attachment_remove_at(mouse.column, mouse.row)
                        .is_some_and(|image| Arc::ptr_eq(&image, &pressed))
                    {
                        self.chat.composer_attachments.retain(|attachment| {
                            attachment
                                .image()
                                .is_none_or(|image| !Arc::ptr_eq(image, &pressed))
                        });
                    }
                    return;
                }
                if let Some(pressed) = self.chat.pressed_block.take() {
                    if self.transcript_block_at(mouse.column, mouse.row).as_ref() == Some(&pressed)
                    {
                        self.activate_clicked_conversation_block(&pressed);
                    }
                }
            }
            MouseEventKind::Drag(_) => {
                self.chat.pressed_block = None;
                self.chat.pressed_attachment_remove = None;
            }
            _ => {}
        }
    }

    /// Text tabs scroll the viewport. List tabs move the selection instead.
    fn scroll_tab(&mut self, delta: i32) {
        match self.tab {
            Tab::Chat => {
                self.normalize_conversation_focus();
                if self.chat.focused_block.is_some() {
                    self.scroll_focused_block(delta);
                } else if delta < 0 {
                    self.chat_scroll_up(delta.unsigned_abs() as u16);
                } else {
                    self.chat_scroll_down(delta as u16);
                }
            }
            Tab::Config => {
                if delta < 0 {
                    self.config_scroll_up(delta.unsigned_abs() as u16);
                } else {
                    self.config_scroll_down(delta as u16);
                }
            }
            Tab::Sessions => {
                let selected =
                    scroll_selection(self.sessions.selected, self.sessions.sessions.len(), delta);
                self.sessions.select(selected);
            }
            Tab::Mcp => {
                self.mcp.selected =
                    scroll_selection(self.mcp.selected, self.mcp.servers.len(), delta);
            }
            Tab::Schedules => {
                self.schedules.selected = scroll_selection(
                    self.schedules.selected,
                    self.schedules.schedules.len(),
                    delta,
                );
            }
            Tab::Skills => {
                self.skills.selected =
                    scroll_selection(self.skills.selected, self.skills.skills.len(), delta);
            }
        }
    }

    fn attachment_remove_at(&self, column: u16, row: u16) -> Option<Arc<ClipboardImage>> {
        let position = ratatui::layout::Position::new(column, row);
        self.chat
            .attachment_remove_buttons
            .borrow()
            .iter()
            .find(|(area, _)| area.contains(position))
            .map(|(_, image)| Arc::clone(image))
    }

    fn transcript_block_at(&self, column: u16, row: u16) -> Option<String> {
        use ratatui::layout::Position;

        let area = self.chat.transcript_area.get();
        if !area.contains(Position::new(column, row)) {
            return None;
        }
        let scroll = if self.chat.auto_scroll {
            self.chat.max_scroll.get()
        } else {
            self.chat.scroll_offset.min(self.chat.max_scroll.get())
        };
        let line = scroll.saturating_add(row - area.y);
        self.chat
            .block_line_ranges
            .borrow()
            .iter()
            .find(|range| (range.start..=range.end).contains(&line))
            .map(|range| range.id.clone())
    }

    fn activate_clicked_conversation_block(&mut self, id: &str) {
        let blocks = self.conversation_blocks();
        let Some((index, block)) = blocks.iter().enumerate().find(|(_, block)| block.id == id)
        else {
            return;
        };
        if let ConversationBlockKind::SubAgent { child } = block.kind {
            self.resume_session(child.child_session_id.clone());
        } else if block.expandable() {
            self.focus_conversation_block_at(index);
            self.toggle_conversation_details();
        }
    }
}

/// Move a list selection by `delta` (positive = down, negative = up),
/// clamped to `[0, len-1]` (or `0` when the list is empty). Shared by every
/// list tab's mouse-wheel handling in `App::handle_mouse`.
fn scroll_selection(selected: usize, len: usize, delta: i32) -> usize {
    if len == 0 {
        return 0;
    }
    let next = selected as i64 + delta as i64;
    next.clamp(0, (len - 1) as i64) as usize
}
